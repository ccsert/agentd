package chaos_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	v1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestChaos1LostClaimResponse(t *testing.T) {
	t.Parallel()
	for _, recoveredEpoch := range []int64{1, 2} {
		t.Run(fmt.Sprintf("redispatch_epoch_%d", recoveredEpoch), func(t *testing.T) {
			t.Parallel()
			const lost, revoked = "run-lost-claim", "run-revoked"
			uploads := newChaosUploads(t)
			dropped := make(chan struct{})
			retrying := make(chan *v1.ClaimRunsRequest, 1)
			allowRetry := make(chan struct{})
			released := make(chan struct{}, 1)
			finished := make(chan *v1.CompleteRunRequest, 2)
			var intercepted, committed, releaseSent atomic.Bool
			var claims atomic.Int32
			plane := &chaosPlane{pollOnly: true, push: uploads.push}
			plane.claim = func(ctx context.Context, req *v1.ClaimRunsRequest) (*v1.ClaimRunsResponse, error) {
				switch claims.Add(1) {
				case 1:
					committed.Store(true)
					return &v1.ClaimRunsResponse{Runs: []*v1.ClaimedRun{chaosAssignment(lost, 1)}}, nil
				case 2:
					retrying <- req
					select {
					case <-allowRetry:
					case <-ctx.Done():
						return nil, ctx.Err()
					}
					if committed.Load() && !slices.Contains(req.GetHeldRunIds(), lost) {
						return &v1.ClaimRunsResponse{Runs: []*v1.ClaimedRun{
							chaosAssignment(lost, recoveredEpoch), chaosAssignment(revoked, 1),
						}}, nil
					}
				default:
					if slices.Contains(req.GetHeldRunIds(), revoked) && releaseSent.CompareAndSwap(false, true) {
						return &v1.ClaimRunsResponse{
							ReleaseRunIds: []string{revoked},
							Runs:          []*v1.ClaimedRun{chaosAssignment(lost, recoveredEpoch)},
						}, nil
					}
					if releaseSent.Load() && len(req.GetHeldRunIds()) == 0 {
						select {
						case released <- struct{}{}:
						default:
						}
					}
				}
				return &v1.ClaimRunsResponse{}, nil
			}
			plane.complete = func(req *v1.CompleteRunRequest) *v1.CompleteRunResponse {
				finished <- req
				return &v1.CompleteRunResponse{Accepted: true}
			}
			endpoint := serveChaosPlane(t, plane, false, func(next http.Handler) http.Handler {
				return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path != agentdv1connect.ControlPlaneServiceClaimRunsProcedure || !intercepted.CompareAndSwap(false, true) {
						next.ServeHTTP(w, r)
						return
					}
					// Run the real RPC handler to commit the assignment, keeping
					// its response entirely off the socket.
					recorded := httptest.NewRecorder()
					next.ServeHTTP(recorded, r)
					if recorded.Code != http.StatusOK || !committed.Load() {
						t.Errorf("assignment was not committed before disconnect: HTTP %d", recorded.Code)
					}
					conn, _, err := http.NewResponseController(w).Hijack()
					if err != nil {
						t.Errorf("hijacking first ClaimRuns: %v", err)
						return
					}
					if err := conn.Close(); err != nil {
						t.Errorf("closing first ClaimRuns connection: %v", err)
					}
					close(dropped)
				})
			})
			node := openChaosNode(t, filepath.Join(t.TempDir(), "state.db"), "claim-node", nil)
			db := inspectChaosDB(t, node.path)
			node.connect(t, endpoint)
			awaitChaos(t, dropped, "committed ClaimRuns to lose its response")
			retry := awaitChaos(t, retrying, "next ClaimRuns request")
			if retry.GetClaimRequestId() == "" || len(retry.GetHeldRunIds()) != 0 {
				t.Fatalf("retry must report no held leases: %v", retry)
			}
			if _, err := node.store.GetRun(t.Context(), lost); !errors.Is(err, spi.ErrRunNotFound) {
				t.Fatalf("lost response unexpectedly created a run: %v", err)
			}
			requireNoChaosLeases(t, node)
			close(allowRetry)

			first := awaitChaos(t, node.driver.opened, "first claimed run")
			second := awaitChaos(t, node.driver.opened, "second claimed run")
			opened := map[string]*chaosSession{first.id: first, second.id: second}
			run, orphan := opened[lost], opened[revoked]
			if run == nil || orphan == nil {
				t.Fatalf("unexpected assignments: %q, %q", first.id, second.id)
			}
			if !awaitChaos(t, orphan.closed, "release_run_ids to force-close the revoked session") {
				t.Fatal("revoked session was not force-closed")
			}
			waitForChaos(t, "revoked lease retired", func(ctx context.Context) bool {
				obsolete, err := node.kernel.GetRun(ctx, revoked)
				return err == nil && obsolete.GetFailure().GetCode() == v1.FailureCode_FAILURE_CODE_FENCING_REJECTED
			})
			run.emit(1, 1)
			run.succeed()
			report := awaitChaos(t, finished, "recovered run completion")
			if report.GetRunId() != lost || report.GetLeaseEpoch() != recoveredEpoch || report.GetTerminalState() != v1.RunState_RUN_STATE_SUCCEEDED {
				t.Fatalf("unexpected completion: %v", report)
			}
			waitForChaos(t, "durable completion acknowledgment", func(ctx context.Context) bool {
				return outboxHasStatus(ctx, db, lost, "acked")
			})
			awaitChaos(t, released, "subsequent ClaimRuns with no ghost leases")
			requireNoChaosLeases(t, node)
			requireNoChaosUploads(t, node)
			if got, _ := uploads.tail(run.stream); got != 3 {
				t.Fatalf("uploaded %d records for recovered run, want 3", got)
			}
			if got, _ := uploads.tail(orphan.stream); got != 0 {
				t.Fatalf("uploaded %d records for revoked run, want 0", got)
			}
			select {
			case duplicate := <-node.driver.opened:
				t.Fatalf("duplicate runtime execution: %s", duplicate.id)
			default:
			}
		})
	}
}

func TestChaos2StaleLeaseEpochFencing(t *testing.T) {
	t.Parallel()
	for _, rpc := range []string{
		agentdv1connect.ControlPlaneServicePushEventsProcedure,
		agentdv1connect.ControlPlaneServiceRenewLeaseProcedure,
		agentdv1connect.ControlPlaneServiceCompleteRunProcedure,
	} {
		t.Run(filepath.Base(rpc), func(t *testing.T) {
			t.Parallel()
			testChaosFencing(t, rpc)
		})
	}
}

func testChaosFencing(t *testing.T, fencedRPC string) {
	t.Helper()
	const runID, machineA, machineB = "run-fenced", "daemon-A", "daemon-B"
	completionCase := fencedRPC == agentdv1connect.ControlPlaneServiceCompleteRunProcedure
	uploads := newChaosUploads(t)
	var epoch atomic.Int64
	epoch.Store(1)
	var assignedA, assignedB, blockCompleteA, http2 atomic.Bool
	var phase atomic.Int32 // 0 connected, 1 partitioned, 2 recovering the selected write path
	partitioned := make(chan struct{}, 1)
	rejected := make(chan string, 8)
	finished := make(chan *v1.CompleteRunRequest, 2)
	fenced := func(method, machine, id string, lease int64) bool {
		wantEpoch := epoch.Load()
		wantMachine := machineA
		if wantEpoch == 2 {
			wantMachine = machineB
		}
		if id == runID && machine == wantMachine && lease == wantEpoch {
			return false
		}
		if id != runID || machine != machineA || lease != 1 || wantEpoch != 2 {
			t.Errorf("%s rejected unexpected identity: %s/%s epoch=%d, current=%s/%d", method, machine, id, lease, wantMachine, wantEpoch)
		}
		select {
		case rejected <- method:
		default:
		}
		return true
	}
	plane := &chaosPlane{pollOnly: true, leaseTTL: 3}
	plane.claim = func(_ context.Context, req *v1.ClaimRunsRequest) (*v1.ClaimRunsResponse, error) {
		var claimEpoch int64
		switch req.GetMachineId() {
		case machineA:
			if epoch.Load() == 1 && assignedA.CompareAndSwap(false, true) {
				claimEpoch = 1
			}
		case machineB:
			if epoch.Load() == 2 && assignedB.CompareAndSwap(false, true) {
				claimEpoch = 2
			}
		}
		resp := &v1.ClaimRunsResponse{}
		if claimEpoch != 0 {
			assignment := chaosAssignment(runID, claimEpoch)
			assignment.Lease.ExpiresAt = timestamppb.New(time.Now().Add(time.Minute))
			resp.Runs = []*v1.ClaimedRun{assignment}
		}
		return resp, nil
	}
	plane.push = func(req *v1.PushEventsRequest) *v1.PushEventsResponse {
		if fenced(agentdv1connect.ControlPlaneServicePushEventsProcedure, req.GetMachineId(), req.GetRunId(), req.GetLeaseEpoch()) {
			return &v1.PushEventsResponse{Fenced: true}
		}
		return uploads.push(req)
	}
	plane.renew = func(req *v1.RenewLeaseRequest) *v1.RenewLeaseResponse {
		if fenced(agentdv1connect.ControlPlaneServiceRenewLeaseProcedure, req.GetMachineId(), req.GetRunId(), req.GetLeaseEpoch()) {
			return &v1.RenewLeaseResponse{Fenced: true}
		}
		resp := renewedChaosLease(req)
		resp.Lease.ExpiresAt = timestamppb.New(time.Now().Add(time.Minute))
		return resp
	}
	plane.complete = func(req *v1.CompleteRunRequest) *v1.CompleteRunResponse {
		if fenced(agentdv1connect.ControlPlaneServiceCompleteRunProcedure, req.GetMachineId(), req.GetRunId(), req.GetLeaseEpoch()) {
			return &v1.CompleteRunResponse{Fenced: true}
		}
		finished <- req
		return &v1.CompleteRunResponse{Accepted: true}
	}
	endpoint := serveChaosPlane(t, plane, true, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.ProtoMajor == 2 {
				http2.Store(true)
			}
			if r.Header.Get("Authorization") == "Bearer "+machineA {
				path := r.URL.Path
				switch phase.Load() {
				case 1:
					http.Error(w, "node partitioned", http.StatusServiceUnavailable)
					select {
					case partitioned <- struct{}{}:
					default:
					}
					return
				case 2:
					// Restore the targeted write path first. The first fencing
					// response will retire the lease and suppress later writes.
					if path != fencedRPC && (path == agentdv1connect.ControlPlaneServicePushEventsProcedure ||
						path == agentdv1connect.ControlPlaneServiceRenewLeaseProcedure ||
						path == agentdv1connect.ControlPlaneServiceCompleteRunProcedure) {
						http.Error(w, "write path still partitioned", http.StatusServiceUnavailable)
						return
					}
				default:
					if blockCompleteA.Load() && path == agentdv1connect.ControlPlaneServiceCompleteRunProcedure {
						http.Error(w, "completion path partitioned", http.StatusServiceUnavailable)
						return
					}
				}
			}
			next.ServeHTTP(w, r)
		})
	})
	h2 := http.DefaultTransport.(*http.Transport).Clone()
	h2.Protocols = &http.Protocols{}
	h2.Protocols.SetUnencryptedHTTP2(true)
	t.Cleanup(h2.CloseIdleConnections)
	client := &http.Client{Transport: h2}
	a := openChaosNode(t, filepath.Join(t.TempDir(), "state.db"), machineA, nil)
	b := openChaosNode(t, filepath.Join(t.TempDir(), "state.db"), machineB, nil)
	dbA, dbB := inspectChaosDB(t, a.path), inspectChaosDB(t, b.path)
	a.connect(t, endpoint, client)
	b.connect(t, endpoint, client)
	old := awaitChaos(t, a.driver.opened, "epoch-1 runtime")
	old.emit(1, 3)
	waitForChaos(t, "epoch-1 WAL acknowledgment", func(ctx context.Context) bool {
		_, acked, err := a.store.GetStreamCursor(ctx, old.stream)
		return err == nil && acked == 3
	})

	wantOldRecords := 3
	if completionCase {
		blockCompleteA.Store(true)
		old.succeed()
		wantOldRecords = 5
		waitForChaos(t, "epoch-1 terminal pending after a rejected delivery", func(ctx context.Context) bool {
			var attempts int
			err := dbA.QueryRowContext(ctx, "SELECT attempt_count FROM terminal_outbox WHERE run_id = ? AND status = 'pending'", runID).Scan(&attempts)
			return err == nil && attempts > 0
		})
	}
	phase.Store(1)
	awaitChaos(t, partitioned, "daemon A partition")
	epoch.Store(2)
	replacement := awaitChaos(t, b.driver.opened, "epoch-2 runtime")
	if !completionCase {
		old.emit(4, 4)
		waitForChaos(t, "stale local WAL persisted during partition", func(ctx context.Context) bool {
			latest, acked, err := a.store.GetStreamCursor(ctx, old.stream)
			return err == nil && latest == 4 && acked == 3
		})
	}
	phase.Store(2)
	if got := awaitChaos(t, rejected, "control plane to fence the stale write"); got != fencedRPC {
		t.Fatalf("fenced RPC = %s, want %s", got, fencedRPC)
	}
	if !completionCase && !awaitChaos(t, old.closed, "forced shutdown of epoch-1 runtime") {
		t.Fatal("stale runtime was not force-closed")
	}
	waitForChaos(t, "epoch-1 fencing terminal persisted", func(ctx context.Context) bool {
		run, err := a.kernel.GetRun(ctx, runID)
		return err == nil && run.GetState() == v1.RunState_RUN_STATE_FAILED &&
			run.GetFailure().GetCode() == v1.FailureCode_FAILURE_CODE_FENCING_REJECTED
	})
	requireNoChaosLeases(t, a)
	requireNoChaosUploads(t, a)
	var replayed int
	err := a.kernel.Subscribe(t.Context(), old.stream, 0, false, func(rec *v1.RecordEnvelope) error {
		replayed++
		if rec.GetStreamId() != old.stream || rec.GetSeq() != uint64(replayed) {
			return fmt.Errorf("unexpected WAL record %s/%d at position %d", rec.GetStreamId(), rec.GetSeq(), replayed)
		}
		return nil
	})
	wantLocalRecords := 5
	if completionCase {
		wantLocalRecords = 6
	}
	if err != nil || replayed != wantLocalRecords {
		t.Fatalf("fenced WAL replay: %d records, %v", replayed, err)
	}
	if completionCase && !outboxHasStatus(t.Context(), dbA, runID, "quarantined") {
		t.Fatal("stale terminal report was not quarantined")
	}

	phase.Store(0)
	blockCompleteA.Store(false)
	replacement.emit(1, 3)
	replacement.succeed()
	report := awaitChaos(t, finished, "epoch-2 completion")
	if !http2.Load() || report.GetMachineId() != machineB || report.GetLeaseEpoch() != 2 || report.GetRunId() != runID ||
		report.GetTerminalState() != v1.RunState_RUN_STATE_SUCCEEDED {
		t.Fatalf("replacement completion over h2c=%t: %v", http2.Load(), report)
	}
	waitForChaos(t, "epoch-2 terminal acknowledgment", func(ctx context.Context) bool {
		return outboxHasStatus(ctx, dbB, runID, "acked")
	})
	if count, _ := uploads.tail(old.stream); count != wantOldRecords {
		t.Fatalf("control plane accepted stale WAL: got %d epoch-1 records, want %d", count, wantOldRecords)
	}
	if count, _ := uploads.tail(replacement.stream); count != 5 {
		t.Fatalf("control plane received %d epoch-2 records, want 5", count)
	}
	requireNoChaosUploads(t, b)
	requireNoChaosLeases(t, b)
}

func TestChaos3NetworkOutageWALResumption(t *testing.T) {
	t.Parallel()
	const (
		runID     = "run-wal-outage"
		watermark = 10
		buffered  = 250
	)
	duration := 1500 * time.Millisecond
	if value := os.Getenv("AGENTD_CHAOS_OUTAGE_DURATION"); value != "" {
		var err error
		duration, err = time.ParseDuration(value)
		if err != nil || duration < time.Millisecond {
			t.Fatalf("invalid AGENTD_CHAOS_OUTAGE_DURATION %q, want a duration of at least 1ms", value)
		}
	}
	t.Logf("outage duration %s", duration)

	node := openChaosNode(t, filepath.Join(t.TempDir(), "state.db"), "wal-node", nil)
	db := inspectChaosDB(t, node.path)
	uploads := newChaosUploads(t)
	dropAttach := make(chan struct{})
	rejected := make(chan struct{}, 1)
	finished := make(chan *v1.CompleteRunRequest, 2)
	var offline, assigned, attachedHTTP2, dropReplayACK atomic.Bool
	plane := &chaosPlane{leaseTTL: 120, push: uploads.push}
	plane.attach = func(ctx context.Context, stream *connect.BidiStream[v1.AttachRequest, v1.AttachResponse]) error {
		first, err := stream.Receive()
		if err != nil {
			return err
		}
		if first.GetHeartbeat().GetMachineId() != node.driver.machine {
			t.Errorf("unexpected Attach greeting: %v", first)
		}
		if assigned.CompareAndSwap(false, true) {
			if err := stream.Send(&v1.AttachResponse{Message: &v1.AttachResponse_AssignRun{
				AssignRun: chaosAssignment(runID, 1),
			}}); err != nil {
				return err
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-dropAttach:
				return connect.NewError(connect.CodeUnavailable, errors.New("network outage"))
			}
		}
		for {
			if err := stream.Send(&v1.AttachResponse{Message: &v1.AttachResponse_Heartbeat{Heartbeat: &v1.HeartbeatResponse{}}}); err != nil {
				return err
			}
			if _, err := stream.Receive(); err != nil {
				return err
			}
		}
	}
	streamID := node.driver.machine + "-" + runID
	plane.complete = func(req *v1.CompleteRunRequest) *v1.CompleteRunResponse {
		ctx, cancel := context.WithTimeout(context.Background(), chaosTimeout)
		defer cancel()
		latest, acked, err := node.store.GetStreamCursor(ctx, streamID)
		count, tail := uploads.tail(streamID)
		if err != nil || count != watermark+buffered+2 || latest != uint64(count) || acked != latest ||
			tail.GetControlEvent().GetKind() != v1.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL {
			t.Errorf("CompleteRun preceded final WAL acknowledgment: received=%d latest=%d acked=%d tail=%v err=%v", count, latest, acked, tail, err)
		}
		finished <- req
		return &v1.CompleteRunResponse{Accepted: true}
	}
	endpoint := serveChaosPlane(t, plane, true, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if offline.Load() {
				http.Error(w, "network outage", http.StatusServiceUnavailable)
				select {
				case rejected <- struct{}{}:
				default:
				}
				return
			}
			if r.URL.Path == agentdv1connect.ControlPlaneServiceAttachProcedure && r.ProtoMajor == 2 {
				attachedHTTP2.Store(true)
			}
			if r.URL.Path == agentdv1connect.ControlPlaneServicePushEventsProcedure && dropReplayACK.CompareAndSwap(true, false) {
				// Persist the first replay batch and lose its ACK on the wire.
				response := httptest.NewRecorder()
				next.ServeHTTP(response, r)
				if response.Code != http.StatusOK {
					t.Errorf("failed to accept replay batch before dropping ACK: HTTP %d", response.Code)
				}
				http.Error(w, "replay acknowledgment lost", http.StatusServiceUnavailable)
				return
			}
			next.ServeHTTP(w, r)
		})
	})
	node.connect(t, endpoint)
	run := awaitChaos(t, node.driver.opened, "HTTP/2 Attach assignment")
	if !attachedHTTP2.Load() {
		t.Fatal("runtime was not assigned over h2c Attach")
	}
	run.emit(1, watermark)
	waitForChaos(t, "pre-outage WAL acknowledgment", func(ctx context.Context) bool {
		latest, acked, err := node.store.GetStreamCursor(ctx, run.stream)
		return err == nil && latest == watermark && acked == watermark
	})

	offline.Store(true)
	close(dropAttach)
	// Space out runtime emissions over the outage. This clock drives the
	// fault itself. Convergence and recovery use explicit observations.
	deadline := time.NewTimer(duration)
	defer deadline.Stop()
	const burst = 5
	tick := time.NewTicker(duration / (buffered / burst))
	defer tick.Stop()
	for first := watermark + 1; first <= watermark+buffered; first += burst {
		select {
		case <-tick.C:
			run.emit(first, first+burst-1)
		case <-t.Context().Done():
			t.Fatal(t.Context().Err())
		}
	}
	tick.Stop()
	<-deadline.C
	awaitChaos(t, rejected, "503 from the disconnected control plane")
	waitForChaos(t, "unacknowledged WAL buffered in SQLite", func(ctx context.Context) bool {
		latest, acked, err := node.store.GetStreamCursor(ctx, run.stream)
		return err == nil && latest == watermark+buffered && acked == watermark
	})
	var stored int
	if err := db.QueryRowContext(t.Context(), "SELECT count(*) FROM event_wal WHERE stream_id = ?", run.stream).Scan(&stored); err != nil || stored != watermark+buffered {
		t.Fatalf("durable WAL during outage: %d records, %v", stored, err)
	}
	if count, _ := uploads.tail(run.stream); count != watermark {
		t.Fatalf("control plane received %d records during outage, want watermark %d", count, watermark)
	}

	dropReplayACK.Store(true)
	offline.Store(false)
	run.succeed()
	// A long outage can drive production reconnect backoff up to 45s.
	recoveryTimeout := chaosTimeout
	if duration > 3*time.Second {
		recoveryTimeout = time.Minute
	}
	report := awaitChaosWithin(t, finished, recoveryTimeout, "completion after WAL replay")
	if dropReplayACK.Load() {
		t.Fatal("replay ACK was not dropped")
	}
	if report.GetRunId() != runID || report.GetLeaseEpoch() != 1 || report.GetTerminalState() != v1.RunState_RUN_STATE_SUCCEEDED {
		t.Fatalf("unexpected completion after reconnect: %v", report)
	}
	waitForChaos(t, "replayed run's terminal acknowledgment", func(ctx context.Context) bool {
		return outboxHasStatus(ctx, db, runID, "acked")
	})
	requireNoChaosUploads(t, node)
	requireNoChaosLeases(t, node)
}
