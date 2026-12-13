package chaos_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agentd.dev/agentd/internal/transport"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"
)

// Independent control planes may allocate exactly the same run and session IDs.
const sharedPlaneRun = "shared-run"

func TestChaosDualControlPlaneRecovery(t *testing.T) {
	t.Parallel()
	// Keep the applications alive through tunnel cleanup, even on a fatal assertion.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 90*time.Second)
	t.Cleanup(cancel)
	root := chaosProfileTempDir(t)
	pair := []*dualPlaneNode{
		startDualPlaneNode(t, ctx, root, "alpha", 11),
		startDualPlaneNode(t, ctx, root, "beta", 23),
	}
	a, b := pair[0], pair[1]
	if a.address == b.address || a.token == b.token || a.app.MachineID == b.app.MachineID || a.endpoint == b.endpoint {
		t.Fatal("profiles share a listener, local token, machine identity or control plane")
	}
	assertDifferentProfileFiles(t, a.app.Config.StateDBPath(), b.app.Config.StateDBPath(), 0)
	for _, node := range pair {
		node.run = awaitChaos(t, node.opened, "assignment over HTTP/2 Attach")
		node.emit(4)
		node.checkCursor(t, node.latest, true)
	}

	for i, down := range pair {
		peer := pair[1-i]
		// Cut only Attach first. Require a working poll with the original
		// lease before taking all RPCs offline on that endpoint.
		down.pollOnly.Store(true)
		waitForChaos(t, down.name+" polling fallback", func(ctx context.Context) bool {
			return down.polled.Load() && down.connected(ctx, true)
		})
		down.emit(3)
		down.checkCursor(t, down.latest, true)
		from := down.latest
		down.offline.Store(true)
		down.emit(121)
		down.checkCursor(t, from, false)
		peer.emit(13)
		peer.checkCursor(t, peer.latest, true)
		down.checkCursor(t, from, false)
		down.resume(from)
		down.checkCursor(t, down.latest, true)
		t.Logf("%s polling then outage: %d -> %d, peer %s advanced to %d", down.name, from, down.latest, peer.name, peer.latest)
	}

	// Buffer both terminal reports offline. Recover in reverse order;
	// the first ACK must not unblock the other profile's identical run ID.
	var before [2]int
	for i, node := range pair {
		before[i] = node.latest
		node.offline.Store(true)
		node.emit(110)
		node.run.succeed()
		node.finished = true
		node.latest += 2 // TURN_ENDED and RUN_TERMINAL
	}
	for i, node := range pair {
		node.checkCursor(t, before[i], false)
	}
	for _, i := range []int{1, 0} {
		node := pair[i]
		node.resume(before[i])
		node.checkCursor(t, node.latest, true)
		if i == 1 {
			a.checkCursor(t, before[0], false)
		}
	}
	for i, node := range pair {
		node.verify(t, pair[1-i])
	}
	for _, node := range pair {
		node.stopTunnel()
		if err := node.db.Close(); err != nil {
			t.Fatal(err)
		}
		node.cancel()
		awaitChaos(t, node.done, node.name+" shutdown")
		assertProfileFileGone(t, node.app.Config.StateDBPath()+"-wal")
		if runtime.GOOS != "windows" {
			assertProfileFileGone(t, node.app.Config.SocketPath())
		}
	}
}

type dualPlaneNode struct {
	*chaosProfile
	name, endpoint string
	epoch          int64
	db             *sql.DB
	opened         chan *chaosSession
	run            *chaosSession
	latest         int
	finished       bool
	uploads        *chaosUploads
	pollOnly       atomic.Bool
	polled         atomic.Bool
	offline        atomic.Bool
	assigned       atomic.Bool
	attached       atomic.Bool
	completions    atomic.Int32
	replayStart    atomic.Uint64
	stopTunnel     func()
}

func startDualPlaneNode(t *testing.T, ctx context.Context, root, name string, epoch int64) *dualPlaneNode {
	t.Helper()
	p := launchChaosProfile(t, ctx, root, name)
	p.connect(t, ctx)
	n := &dualPlaneNode{
		chaosProfile: p, name: name, epoch: epoch, uploads: newChaosUploads(t),
		db: inspectChaosDB(t, p.app.Config.StateDBPath()), opened: make(chan *chaosSession, 2),
	}
	// Use the application's listener, kernel, bus and SQLite with the real
	// tunnel. Inject the fixture token directly and never probe host CLIs.
	for _, id := range p.app.Runtimes.IDs() {
		p.app.Runtimes.Unregister(id)
	}
	p.app.Runtimes.MustRegister(&chaosDriver{machine: name, opened: n.opened})
	n.endpoint = n.serve(t)
	cfg := p.app.Config
	cfg.ControlPlaneEndpoint, cfg.MaxConcurrentRuns = n.endpoint, 1
	tunnel := transport.NewTunnelClient(cfg, p.app.MachineID, p.secret, p.app.Kernel, p.app.Store, p.app.Logger).WithEventBus(p.app.Bus)
	tunnelCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	var wg sync.WaitGroup
	wg.Go(func() { done <- tunnel.RunLoop(tunnelCtx) })
	n.stopTunnel = sync.OnceFunc(func() {
		cancel()
		select {
		case err := <-done:
			wg.Wait()
			if !errors.Is(err, context.Canceled) {
				t.Errorf("%s tunnel shutdown: %v", name, err)
			}
		case <-time.After(5 * time.Second):
			t.Errorf("%s tunnel did not stop", name)
		}
	})
	t.Cleanup(n.stopTunnel)
	return n
}

func (n *dualPlaneNode) serve(t *testing.T) string {
	t.Helper()
	machine, streamID := n.app.MachineID, n.name+"-"+sharedPlaneRun
	plane := &chaosPlane{leaseTTL: 120}
	plane.attach = func(_ context.Context, s *connect.BidiStream[pb.AttachRequest, pb.AttachResponse]) error {
		first := true
		for {
			in, err := s.Receive()
			if err != nil {
				return err
			}
			if in.GetMachineId() != machine || in.GetHeartbeat().GetMachineId() != machine {
				t.Errorf("%s: foreign Attach heartbeat", n.name)
			}
			if n.pollOnly.Load() || n.offline.Load() {
				return connect.NewError(connect.CodeUnavailable, errors.New("Attach interrupted"))
			}
			msg := &pb.AttachResponse{Message: &pb.AttachResponse_Heartbeat{Heartbeat: &pb.HeartbeatResponse{}}}
			if first && n.assigned.CompareAndSwap(false, true) {
				msg.Message = &pb.AttachResponse_AssignRun{AssignRun: chaosAssignment(sharedPlaneRun, n.epoch)}
			}
			if err := s.Send(msg); err != nil {
				return err
			}
			if first {
				first = false
				n.attached.Store(true)
				defer n.attached.Store(false)
			}
		}
	}
	plane.claim = func(_ context.Context, req *pb.ClaimRunsRequest) (*pb.ClaimRunsResponse, error) {
		if req.GetMachineId() != machine {
			t.Errorf("%s: foreign polling machine", n.name)
		}
		if slices.Contains(req.GetHeldRunIds(), sharedPlaneRun) && req.GetMaxClaims() == 0 {
			n.polled.Store(true)
		}
		return &pb.ClaimRunsResponse{}, nil
	}
	plane.push = func(req *pb.PushEventsRequest) *pb.PushEventsResponse {
		if req.GetMachineId() != machine || req.GetRunId() != sharedPlaneRun || req.GetStreamId() != streamID || req.GetLeaseEpoch() != n.epoch {
			t.Errorf("%s: foreign WAL identity", n.name)
		}
		for _, rec := range req.GetRecords() {
			if event := rec.GetSemanticEvent(); event != nil && event.GetAttributes()["profile"] != n.name {
				t.Errorf("%s: foreign WAL payload at %d", n.name, rec.GetSeq())
			}
		}
		if seq := n.replayStart.Swap(0); seq != 0 && (len(req.GetRecords()) == 0 || req.Records[0].GetSeq() != seq) {
			t.Errorf("%s: replay did not start at %d", n.name, seq)
		}
		return n.uploads.push(req)
	}
	plane.complete = func(req *pb.CompleteRunRequest) *pb.CompleteRunResponse {
		count, tail := n.uploads.tail(streamID)
		ctx, cancel := context.WithTimeout(context.Background(), chaosTimeout)
		defer cancel()
		latest, acked, err := n.app.Store.GetStreamCursor(ctx, streamID)
		if err != nil || latest != uint64(count) || latest != acked || req.GetMachineId() != machine || req.GetRunId() != sharedPlaneRun || req.GetLeaseEpoch() != n.epoch ||
			req.GetTerminalState() != pb.RunState_RUN_STATE_SUCCEEDED || tail.GetControlEvent().GetKind() != pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL {
			t.Errorf("%s: foreign or premature completion at %d", n.name, count)
		}
		n.completions.Add(1)
		return &pb.CompleteRunResponse{Accepted: true}
	}
	return serveChaosPlane(t, plane, true, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") != "Bearer "+n.secret {
				t.Errorf("%s: unexpected control-plane authorization", n.name)
			}
			if r.URL.Path == agentdv1connect.ControlPlaneServiceAttachProcedure && r.ProtoMajor != 2 {
				t.Errorf("%s: Attach did not negotiate HTTP/2", n.name)
			}
			if n.offline.Load() {
				panic(http.ErrAbortHandler) // Close this connection without any HTTP response.
			}
			next.ServeHTTP(w, r)
		})
	})
}

func (n *dualPlaneNode) resume(acked int) {
	n.replayStart.Store(uint64(acked + 1))
	n.pollOnly.Store(false)
	n.offline.Store(false)
}

func (n *dualPlaneNode) emit(count int) {
	for range count {
		n.latest++
		n.run.events <- &pb.RecordEnvelope{Payload: &pb.RecordEnvelope_SemanticEvent{SemanticEvent: &pb.SemanticEvent{
			Kind: pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA,
			Text: fmt.Sprintf("record %d\n", n.latest), Attributes: map[string]string{"profile": n.name},
		}}}
	}
}

func (n *dualPlaneNode) connected(ctx context.Context, want bool) bool {
	status, err := n.client.GetStatus(ctx, chaosAuth(&pb.GetStatusRequest{SkipRuntimeProbe: true}, n.token))
	return err == nil && status.Msg.GetMachine().GetMachineId() == n.app.MachineID &&
		status.Msg.GetMachine().GetProfileName() == n.name && status.Msg.GetConnectedToControlPlane() == want
}

func (n *dualPlaneNode) checkCursor(t *testing.T, wantAcked int, online bool) {
	t.Helper()
	waitForChaos(t, fmt.Sprintf("%s online=%t latest=%d acked=%d", n.name, online, n.latest, wantAcked), func(ctx context.Context) bool {
		latest, acked, err := n.app.Store.GetStreamCursor(ctx, n.run.stream)
		if err != nil || latest != uint64(n.latest) || acked != uint64(wantAcked) || !n.connected(ctx, online) {
			return false
		}
		count, tail := n.uploads.tail(n.run.stream)
		if count != wantAcked || n.replayStart.Load() != 0 {
			return false
		}
		if !n.finished {
			return n.completions.Load() == 0
		}
		if !online {
			return n.completions.Load() == 0 && outboxHasStatus(ctx, n.db, sharedPlaneRun, "pending")
		}
		return n.completions.Load() == 1 && tail.GetControlEvent().GetKind() == pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL &&
			outboxHasStatus(ctx, n.db, sharedPlaneRun, "acked")
	})
}

func (n *dualPlaneNode) verify(t *testing.T, peer *dualPlaneNode) {
	t.Helper()
	waitForChaos(t, n.name+" recovered HTTP/2 Attach", func(ctx context.Context) bool {
		return n.attached.Load() && n.connected(ctx, true)
	})
	ctx, cancel := context.WithTimeout(t.Context(), chaosTimeout)
	defer cancel()
	records, err := readProfileStream(ctx, n.chaosProfile, &pb.SubscribeEventsRequest{RunId: sharedPlaneRun})
	if err != nil || len(records) != n.latest || n.completions.Load() != 1 || len(n.opened) != 0 {
		t.Fatalf("%s: %d records, %d completions, %d extra sessions: %v", n.name, len(records), n.completions.Load(), len(n.opened), err)
	}
	n.uploads.mu.Lock()
	matches := len(n.uploads.records) == 1 && slices.EqualFunc(records, n.uploads.records[n.run.stream], func(a, b *pb.RecordEnvelope) bool {
		return proto.Equal(a, b)
	})
	n.uploads.mu.Unlock()
	if !matches {
		t.Fatalf("%s: local and remote streams differ", n.name)
	}
	foreign, err := readProfileStream(ctx, n.chaosProfile, &pb.SubscribeEventsRequest{StreamId: peer.run.stream})
	if err != nil || len(foreign) != 0 {
		t.Fatalf("%s sees peer stream: %d records, %v", n.name, len(foreign), err)
	}
	if held, err := n.app.Kernel.HeldRunIDs(ctx); err != nil || len(held) != 0 || n.app.Kernel.ActiveRunCount() != 0 {
		t.Fatalf("%s: outstanding runs %v, %v", n.name, held, err)
	}
	if pending, err := n.app.Store.ListUnackedEventStreams(ctx, 1); err != nil || len(pending) != 0 {
		t.Fatalf("%s: outstanding WAL %v, %v", n.name, pending, err)
	}
	t.Logf("%s Attach restored: %d local and remote records match, one terminal ACK, no foreign records or pending leases", n.name, len(records))
}
