package transport_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/store/sqlite"
	"agentd.dev/agentd/internal/transport"
	"agentd.dev/agentd/internal/workspaces/ephemeral"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
)

type tunnelDriver struct {
	openErr  error
	sessions chan *tunnelSession
	probe    func(context.Context, agentdv1.ProbeLevel) (*agentdv1.RuntimeDescriptor, error)
}

func (*tunnelDriver) ID() string { return "test-runtime" }
func (*tunnelDriver) Family() agentdv1.ProtocolFamily {
	return agentdv1.ProtocolFamily_PROTOCOL_FAMILY_PLUGIN
}
func (*tunnelDriver) Source() string { return "test" }
func (d *tunnelDriver) Probe(ctx context.Context, level agentdv1.ProbeLevel) (*agentdv1.RuntimeDescriptor, error) {
	if d.probe != nil {
		return d.probe(ctx, level)
	}
	return &agentdv1.RuntimeDescriptor{RuntimeId: d.ID(), Installed: true}, nil
}
func (d *tunnelDriver) OpenSession(_ context.Context, req spi.OpenRequest) (spi.RuntimeSession, error) {
	if d.openErr != nil {
		return nil, d.openErr
	}
	s := &tunnelSession{runID: req.Spec.GetRunId(), events: make(chan *agentdv1.RecordEnvelope, 512)}
	d.sessions <- s
	return s, nil
}

type tunnelSession struct {
	runID     string
	events    chan *agentdv1.RecordEnvelope
	closeOnce sync.Once
	forced    atomic.Bool
	withdraws atomic.Int32
	answers   atomic.Int32
}

func (s *tunnelSession) StreamID() string                                   { return s.runID + "-stream" }
func (*tunnelSession) NativeSessionHandle() string                          { return "native-test-handle" }
func (*tunnelSession) EffectiveCapabilities() *agentdv1.RuntimeCapabilities { return nil }
func (s *tunnelSession) Events() <-chan *agentdv1.RecordEnvelope            { return s.events }
func (*tunnelSession) Deliver(context.Context, string, *agentdv1.ActorRef, *agentdv1.DeliverInputCommand) (*agentdv1.CommandResult, error) {
	return &agentdv1.CommandResult{Accepted: true}, nil
}
func (*tunnelSession) Abort(context.Context, string) error { return nil }
func (s *tunnelSession) Withdraw(context.Context, string) error {
	s.withdraws.Add(1)
	return nil
}
func (s *tunnelSession) AnswerInteraction(context.Context, *agentdv1.AnswerInteractionCommand) error {
	s.answers.Add(1)
	return nil
}
func (s *tunnelSession) Close(_ context.Context, force bool) agentdv1.CleanupState {
	s.forced.Store(force)
	s.closeOnce.Do(func() { close(s.events) })
	return agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED
}
func (s *tunnelSession) emitText(text string) {
	s.events <- &agentdv1.RecordEnvelope{Payload: &agentdv1.RecordEnvelope_SemanticEvent{SemanticEvent: &agentdv1.SemanticEvent{
		Kind: agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA, Text: text,
	}}}
}
func (s *tunnelSession) succeed() {
	s.events <- &agentdv1.RecordEnvelope{Payload: &agentdv1.RecordEnvelope_ControlEvent{ControlEvent: &agentdv1.ControlEvent{
		Kind: agentdv1.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL, RunState: agentdv1.RunState_RUN_STATE_SUCCEEDED,
	}}}
}

type testPlane struct {
	agentdv1connect.UnimplementedControlPlaneServiceHandler
	registered atomic.Int32
	leaseTTL   int32
	pollOnly   bool
	heartbeat  func(*agentdv1.HeartbeatRequest) (*agentdv1.HeartbeatResponse, error)
	attach     func(context.Context, *connect.BidiStream[agentdv1.AttachRequest, agentdv1.AttachResponse]) error
	claim      func(*agentdv1.ClaimRunsRequest) (*agentdv1.ClaimRunsResponse, error)
	poll       func(*agentdv1.PollCommandsRequest) (*agentdv1.PollCommandsResponse, error)
	ack        func(*agentdv1.AckCommandRequest) (*agentdv1.AckCommandResponse, error)
	push       func(*agentdv1.PushEventsRequest) (*agentdv1.PushEventsResponse, error)
	complete   func(*agentdv1.CompleteRunRequest) (*agentdv1.CompleteRunResponse, error)
	renew      func(*agentdv1.RenewLeaseRequest) (*agentdv1.RenewLeaseResponse, error)
}

func (p *testPlane) RegisterMachine(_ context.Context, _ *connect.Request[agentdv1.RegisterMachineRequest]) (*connect.Response[agentdv1.RegisterMachineResponse], error) {
	p.registered.Add(1)
	resp := &agentdv1.RegisterMachineResponse{
		MachineId: "assigned-machine", HeartbeatIntervalSeconds: 1, LeaseTtlSeconds: p.leaseTTL,
	}
	if p.pollOnly {
		resp.ServerCapabilities = []string{"poll_only"}
	}
	return connect.NewResponse(resp), nil
}
func (p *testPlane) Heartbeat(_ context.Context, req *connect.Request[agentdv1.HeartbeatRequest]) (*connect.Response[agentdv1.HeartbeatResponse], error) {
	if p.heartbeat == nil {
		return connect.NewResponse(&agentdv1.HeartbeatResponse{}), nil
	}
	resp, err := p.heartbeat(req.Msg)
	return connectResult(resp, err)
}
func (p *testPlane) Attach(ctx context.Context, stream *connect.BidiStream[agentdv1.AttachRequest, agentdv1.AttachResponse]) error {
	if p.attach == nil {
		return connect.NewError(connect.CodeUnimplemented, errors.New("Attach disabled"))
	}
	return p.attach(ctx, stream)
}
func (p *testPlane) ClaimRuns(_ context.Context, req *connect.Request[agentdv1.ClaimRunsRequest]) (*connect.Response[agentdv1.ClaimRunsResponse], error) {
	if p.claim == nil {
		return connect.NewResponse(&agentdv1.ClaimRunsResponse{}), nil
	}
	resp, err := p.claim(req.Msg)
	return connectResult(resp, err)
}
func (p *testPlane) PollCommands(_ context.Context, req *connect.Request[agentdv1.PollCommandsRequest]) (*connect.Response[agentdv1.PollCommandsResponse], error) {
	if p.poll == nil {
		return connect.NewResponse(&agentdv1.PollCommandsResponse{}), nil
	}
	resp, err := p.poll(req.Msg)
	return connectResult(resp, err)
}
func (p *testPlane) AckCommand(_ context.Context, req *connect.Request[agentdv1.AckCommandRequest]) (*connect.Response[agentdv1.AckCommandResponse], error) {
	if p.ack == nil {
		return connect.NewResponse(&agentdv1.AckCommandResponse{Accepted: true}), nil
	}
	resp, err := p.ack(req.Msg)
	return connectResult(resp, err)
}
func (p *testPlane) RenewLease(_ context.Context, req *connect.Request[agentdv1.RenewLeaseRequest]) (*connect.Response[agentdv1.RenewLeaseResponse], error) {
	if p.renew == nil {
		return connect.NewResponse(&agentdv1.RenewLeaseResponse{
			Lease: &agentdv1.LeaseRef{RunId: req.Msg.GetRunId(), LeaseEpoch: req.Msg.GetLeaseEpoch()},
		}), nil
	}
	resp, err := p.renew(req.Msg)
	return connectResult(resp, err)
}
func (p *testPlane) PushEvents(_ context.Context, req *connect.Request[agentdv1.PushEventsRequest]) (*connect.Response[agentdv1.PushEventsResponse], error) {
	if p.push == nil {
		return connect.NewResponse(&agentdv1.PushEventsResponse{AckedSeq: lastSeq(req.Msg)}), nil
	}
	resp, err := p.push(req.Msg)
	return connectResult(resp, err)
}
func (p *testPlane) CompleteRun(_ context.Context, req *connect.Request[agentdv1.CompleteRunRequest]) (*connect.Response[agentdv1.CompleteRunResponse], error) {
	if p.complete == nil {
		return connect.NewResponse(&agentdv1.CompleteRunResponse{Accepted: true}), nil
	}
	resp, err := p.complete(req.Msg)
	return connectResult(resp, err)
}

func connectResult[M any](msg *M, err error) (*connect.Response[M], error) {
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(msg), nil
}

func claimedRun(id string) *agentdv1.ClaimedRun {
	return &agentdv1.ClaimedRun{
		Spec:  &agentdv1.RunSpec{RunId: id, RuntimeId: "test-runtime"},
		Lease: &agentdv1.LeaseRef{RunId: id, LeaseEpoch: 3},
	}
}

func withdrawCommand(runID string) *agentdv1.CommandEnvelope {
	return &agentdv1.CommandEnvelope{
		RunId: runID, CommandId: "withdraw-" + runID,
		Command: &agentdv1.CommandEnvelope_Withdraw{Withdraw: &agentdv1.WithdrawCommand{InputId: "input"}},
	}
}

func lastSeq(req *agentdv1.PushEventsRequest) uint64 {
	if records := req.GetRecords(); len(records) > 0 {
		return records[len(records)-1].GetSeq()
	}
	return 0
}

func servePlane(t *testing.T, plane *testPlane, h2 bool, wrap func(http.Handler) http.Handler) *httptest.Server {
	t.Helper()
	_, handler := agentdv1connect.NewControlPlaneServiceHandler(plane)
	if wrap != nil {
		handler = wrap(handler)
	}
	server := httptest.NewUnstartedServer(handler)
	server.Config.Protocols = &http.Protocols{}
	server.Config.Protocols.SetHTTP1(true)
	server.Config.Protocols.SetUnencryptedHTTP2(h2)
	server.Start()
	t.Cleanup(server.Close)
	return server
}

func tunnelFixture(t *testing.T, endpoint string, providers ...spi.WorkspaceProvider) (*transport.TunnelClient, *core.Kernel, *sqlite.Store, *tunnelDriver) {
	return tunnelFixtureWithConfig(t, config.Config{ControlPlaneEndpoint: endpoint, Profile: "test", MaxConcurrentRuns: 2}, providers...)
}

func tunnelFixtureWithConfig(t *testing.T, cfg config.Config, providers ...spi.WorkspaceProvider) (*transport.TunnelClient, *core.Kernel, *sqlite.Store, *tunnelDriver) {
	t.Helper()
	store, err := sqlite.Open(t.Context(), filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	driver := &tunnelDriver{sessions: make(chan *tunnelSession, 8)}
	runtimes := spi.NewRuntimeRegistry()
	runtimes.MustRegister(driver)
	workspaces := spi.NewWorkspaceRegistry(agentdv1.WorkspaceMode_WORKSPACE_MODE_LOCAL_DIR)
	workspaces.MustRegister(ephemeral.New(filepath.Join(t.TempDir(), "scratch")))
	for _, provider := range providers {
		workspaces.MustRegister(provider)
	}
	kernel := core.NewKernel(runtimes, workspaces, store, nil)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := kernel.Shutdown(ctx); err != nil {
			t.Error(err)
		}
	})
	tunnel := transport.NewTunnelClient(cfg, "configured-machine", "test-token", kernel, store, slog.New(slog.NewTextHandler(io.Discard, nil)))
	return tunnel, kernel, store, driver
}

func TestTunnelHeartbeatRuntimeReadiness(t *testing.T) {
	const notProbed = agentdv1.RuntimeAuthState_RUNTIME_AUTH_STATE_NOT_PROBED
	const authenticated = agentdv1.RuntimeAuthState_RUNTIME_AUTH_STATE_AUTHENTICATED
	for _, level := range []string{"none", "local", "account", "models"} {
		t.Run(level, func(t *testing.T) {
			heartbeats := make(chan *agentdv1.HeartbeatRequest, 8)
			plane := &testPlane{pollOnly: true, heartbeat: func(req *agentdv1.HeartbeatRequest) (*agentdv1.HeartbeatResponse, error) {
				select {
				case heartbeats <- req:
				default:
				}
				return &agentdv1.HeartbeatResponse{}, nil
			}}
			server := servePlane(t, plane, false, nil)
			tunnel, _, _, driver := tunnelFixtureWithConfig(t, config.Config{
				ControlPlaneEndpoint: server.URL, Profile: "test", MaxConcurrentRuns: 2,
				HeartbeatProbeLevel: level, HeartbeatProbeIntervalSeconds: 3,
			})
			var localCalls, liveCalls atomic.Int32
			liveStarted := make(chan agentdv1.ProbeLevel, 2)
			releaseLive := make(chan struct{})
			nextProbeCanceled := make(chan struct{})
			driver.probe = func(ctx context.Context, level agentdv1.ProbeLevel) (*agentdv1.RuntimeDescriptor, error) {
				desc := &agentdv1.RuntimeDescriptor{RuntimeId: driver.ID(), Installed: true}
				if level == agentdv1.ProbeLevel_PROBE_LEVEL_LOCAL {
					localCalls.Add(1)
					return desc, nil
				}
				call := liveCalls.Add(1)
				liveStarted <- level
				if call == 1 {
					select {
					case <-releaseLive:
						desc.Authenticated = true
						return desc, nil
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				}
				<-ctx.Done()
				close(nextProbeCanceled)
				return nil, ctx.Err()
			}
			nextHeartbeat := func() []*agentdv1.RuntimeDescriptor {
				t.Helper()
				select {
				case req := <-heartbeats:
					return req.GetRuntimes()
				case <-time.After(5 * time.Second):
					t.Fatal("heartbeat blocked waiting for a runtime probe")
					return nil
				}
			}
			assertState := func(descs []*agentdv1.RuntimeDescriptor, state agentdv1.RuntimeAuthState) {
				t.Helper()
				if len(descs) != 1 || descs[0].GetRuntimeId() != driver.ID() ||
					descs[0].GetAuthState() != state || !descs[0].GetProbedAt().IsValid() {
					t.Fatalf("unexpected heartbeat readiness: %v", descs)
				}
			}
			waitLiveStart := func(want agentdv1.ProbeLevel) {
				t.Helper()
				select {
				case got := <-liveStarted:
					if got != want {
						t.Fatalf("probed at %v, want %v", got, want)
					}
				case <-time.After(5 * time.Second):
					t.Fatal("background probe did not start")
				}
			}

			stop := runTunnel(t, tunnel)
			first := nextHeartbeat()
			switch level {
			case "none":
				if first != nil || nextHeartbeat() != nil || localCalls.Load() != 1 || liveCalls.Load() != 0 {
					t.Fatalf("disabled heartbeat probes: runtimes %v, local=%d live=%d", first, localCalls.Load(), liveCalls.Load())
				}
			case "local":
				assertState(first, notProbed)
				assertState(nextHeartbeat(), notProbed)
				if localCalls.Load() != 1 || liveCalls.Load() != 0 {
					t.Fatalf("local seed ignored the probe interval: local=%d live=%d", localCalls.Load(), liveCalls.Load())
				}
			default:
				wantLevel := agentdv1.ProbeLevel_PROBE_LEVEL_ACCOUNT
				if level == "models" {
					wantLevel = agentdv1.ProbeLevel_PROBE_LEVEL_MODELS
				}
				assertState(first, notProbed)
				waitLiveStart(wantLevel)
				assertState(nextHeartbeat(), notProbed)
				if liveCalls.Load() != 1 {
					t.Fatalf("started %d concurrent live probes", liveCalls.Load())
				}
				close(releaseLive)
				assertState(nextHeartbeat(), authenticated)
				assertState(nextHeartbeat(), authenticated)
				if liveCalls.Load() != 1 {
					t.Fatal("live readiness was refreshed before the configured interval")
				}
				waitLiveStart(wantLevel)
				stop()
				select {
				case <-nextProbeCanceled:
				default:
					t.Error("RunLoop returned before its background runtime probe stopped")
				}
			}
		})
	}
}

func runTunnel(t *testing.T, tunnel *transport.TunnelClient) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- tunnel.RunLoop(ctx) }()
	stop := sync.OnceFunc(func() {
		cancel()
		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Errorf("tunnel exit: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("tunnel goroutines did not stop")
		}
	})
	t.Cleanup(stop)
	return stop
}

func eventually(t *testing.T, description string, condition func() bool) {
	t.Helper()
	timer := time.NewTimer(10 * time.Second)
	defer timer.Stop()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for !condition() {
		select {
		case <-timer.C:
			t.Fatalf("timed out waiting for %s", description)
		case <-ticker.C:
		}
	}
}

func receive[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case result := <-ch:
		return result
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for test message")
		var zero T
		return zero
	}
}

func TestTunnelAttachHTTP2RoundTrip(t *testing.T) {
	assign := claimedRun("attached")
	commandResult := make(chan *agentdv1.CommandResult, 1)
	completion := make(chan *agentdv1.CompleteRunRequest, 1)
	var attachHTTP2, renewable atomic.Bool
	var finalHeartbeat atomic.Bool

	plane := &testPlane{leaseTTL: 2}
	plane.attach = func(_ context.Context, stream *connect.BidiStream[agentdv1.AttachRequest, agentdv1.AttachResponse]) error {
		initial, err := stream.Receive()
		if err != nil {
			return err
		}
		if initial.GetHeartbeat().GetMachineId() != "assigned-machine" || stream.RequestHeader().Get("Authorization") != "Bearer test-token" {
			t.Errorf("Attach hello: %v, auth present: %t", initial, stream.RequestHeader().Get("Authorization") != "")
		}
		if err := stream.Send(&agentdv1.AttachResponse{Message: &agentdv1.AttachResponse_AssignRun{AssignRun: assign}}); err != nil {
			return err
		}
		if err := stream.Send(&agentdv1.AttachResponse{Message: &agentdv1.AttachResponse_Command{Command: withdrawCommand("attached")}}); err != nil {
			return err
		}
		for {
			frame, err := stream.Receive()
			if err != nil {
				return err
			}
			if res := frame.GetCommandResult(); res != nil {
				commandResult <- res
			}
			if hb := frame.GetHeartbeat(); hb != nil {
				if len(hb.GetHeldRunIds()) == 0 {
					finalHeartbeat.Store(true)
				}
				if err := stream.Send(&agentdv1.AttachResponse{Message: &agentdv1.AttachResponse_Heartbeat{Heartbeat: &agentdv1.HeartbeatResponse{}}}); err != nil {
					return err
				}
			}
		}
	}
	plane.claim = func(*agentdv1.ClaimRunsRequest) (*agentdv1.ClaimRunsResponse, error) {
		t.Error("unexpected polling while Attach is active")
		return &agentdv1.ClaimRunsResponse{}, nil
	}
	plane.renew = func(req *agentdv1.RenewLeaseRequest) (*agentdv1.RenewLeaseResponse, error) {
		renewable.Store(true)
		return &agentdv1.RenewLeaseResponse{Lease: &agentdv1.LeaseRef{RunId: req.GetRunId(), LeaseEpoch: 4}}, nil
	}
	plane.complete = func(req *agentdv1.CompleteRunRequest) (*agentdv1.CompleteRunResponse, error) {
		completion <- req
		return &agentdv1.CompleteRunResponse{Accepted: true}, nil
	}
	server := servePlane(t, plane, true, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			if req.URL.Path == agentdv1connect.ControlPlaneServiceAttachProcedure {
				attachHTTP2.Store(req.ProtoMajor == 2)
			}
			next.ServeHTTP(w, req)
		})
	})
	tunnel, _, store, driver := tunnelFixture(t, server.URL)
	runTunnel(t, tunnel)
	session := receive(t, driver.sessions)
	session.emitText("durable summary")
	result := receive(t, commandResult)
	if !attachHTTP2.Load() || plane.registered.Load() == 0 || !result.GetAccepted() || session.withdraws.Load() != 1 {
		t.Fatalf("Attach command: %v, HTTP/2=%v, registered=%d, calls=%d", result, attachHTTP2.Load(), plane.registered.Load(), session.withdraws.Load())
	}
	eventually(t, "WAL acknowledgment and lease renewal", func() bool {
		_, acked, _ := store.GetStreamCursor(t.Context(), session.StreamID())
		run, _ := store.GetRun(t.Context(), session.runID)
		return acked == 1 && renewable.Load() && run.LeaseEpoch == 4
	})
	session.succeed()
	report := receive(t, completion)
	if report.GetRunId() != session.runID || report.GetMachineId() != "assigned-machine" || report.GetLeaseEpoch() != 4 ||
		report.GetTerminalState() != agentdv1.RunState_RUN_STATE_SUCCEEDED || report.GetFinalSummary() != "durable summary" {
		t.Fatalf("unexpected completion: %v", report)
	}
	eventually(t, "completion acknowledgment and periodic heartbeat", func() bool {
		pending, _ := store.ListPendingTerminals(t.Context(), 32)
		latest, acked, _ := store.GetStreamCursor(t.Context(), session.StreamID())
		return len(pending) == 0 && latest == 3 && latest == acked && finalHeartbeat.Load()
	})
}

func TestTunnelClaimAdmissionUsesTotalAndRemoteLimits(t *testing.T) {
	for _, tc := range []struct {
		name   string
		total  int
		remote int
		mode   string
		want   int32
	}{
		{name: "remote bound", total: 4, remote: 2, want: 1},
		{name: "total bound", total: 2, remote: 2, want: 0},
		{name: "disabled", total: 4, remote: 2, mode: config.RemoteDispatchModeDisabled, want: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			requests := make(chan *agentdv1.ClaimRunsRequest, 8)
			plane := &testPlane{claim: func(req *agentdv1.ClaimRunsRequest) (*agentdv1.ClaimRunsResponse, error) {
				select {
				case requests <- req:
				default:
				}
				resp := &agentdv1.ClaimRunsResponse{}
				if tc.want == 0 {
					resp.Runs = []*agentdv1.ClaimedRun{claimedRun("unsolicited")}
				}
				return resp, nil
			}}
			server := servePlane(t, plane, false, nil)
			_, kernel, store, _ := tunnelFixture(t, server.URL)
			ctx := t.Context()
			for _, run := range []struct {
				id    string
				epoch int64
			}{{"local", 0}, {"remote", 1}} {
				result, err := kernel.StartRun(ctx, claimedRun(run.id).GetSpec(), run.epoch)
				if err != nil || result.GetState() != agentdv1.RunState_RUN_STATE_RUNNING {
					t.Fatalf("start fixture run %s: %v, %v", run.id, result, err)
				}
			}
			tunnel := transport.NewTunnelClient(config.Config{
				ControlPlaneEndpoint: server.URL, Profile: "test", MaxConcurrentRuns: tc.total,
				MaxRemoteConcurrentRuns: tc.remote, RemoteDispatchMode: tc.mode,
			}, "configured-machine", "test-token", kernel, store, slog.New(slog.NewTextHandler(io.Discard, nil)))
			runTunnel(t, tunnel)
			for range 2 {
				req := receive(t, requests)
				if req.GetMaxClaims() != tc.want || !slices.Equal(req.GetHeldRunIds(), []string{"remote"}) {
					t.Fatalf("invalid claim request: %v", req)
				}
			}
			if _, err := store.GetRun(ctx, "unsolicited"); !errors.Is(err, spi.ErrRunNotFound) {
				t.Fatalf("unexpected assignment was executed: %v", err)
			}
		})
	}
}

func TestTunnelPollingFallbackAndRelease(t *testing.T) {
	for _, h2 := range []bool{false, true} {
		t.Run(fmt.Sprintf("server_http2_%v", h2), func(t *testing.T) {
			var claims, attachCalls atomic.Int32
			var released, releaseReady atomic.Bool
			acknowledged := make(chan *agentdv1.CommandResult, 8)
			completed := make(chan *agentdv1.CompleteRunRequest, 1)
			plane := &testPlane{attach: func(context.Context, *connect.BidiStream[agentdv1.AttachRequest, agentdv1.AttachResponse]) error {
				attachCalls.Add(1)
				return connect.NewError(connect.CodeUnimplemented, errors.New("polling only"))
			}}
			plane.claim = func(req *agentdv1.ClaimRunsRequest) (*agentdv1.ClaimRunsResponse, error) {
				if claims.Add(1) == 1 {
					return &agentdv1.ClaimRunsResponse{Runs: []*agentdv1.ClaimedRun{claimedRun("polled"), claimedRun("released")}}, nil
				}
				if releaseReady.Load() && slices.Contains(req.GetHeldRunIds(), "released") && released.CompareAndSwap(false, true) {
					return &agentdv1.ClaimRunsResponse{ReleaseRunIds: []string{"released"}}, nil
				}
				return &agentdv1.ClaimRunsResponse{}, nil
			}
			plane.poll = func(req *agentdv1.PollCommandsRequest) (*agentdv1.PollCommandsResponse, error) {
				if slices.Contains(req.GetActiveRunIds(), "polled") {
					return &agentdv1.PollCommandsResponse{Commands: []*agentdv1.CommandEnvelope{withdrawCommand("polled")}}, nil
				}
				return &agentdv1.PollCommandsResponse{}, nil
			}
			plane.ack = func(req *agentdv1.AckCommandRequest) (*agentdv1.AckCommandResponse, error) {
				select {
				case acknowledged <- req.GetResult():
				default:
				}
				return &agentdv1.AckCommandResponse{Accepted: true}, nil
			}
			plane.complete = func(req *agentdv1.CompleteRunRequest) (*agentdv1.CompleteRunResponse, error) {
				completed <- req
				return &agentdv1.CompleteRunResponse{Accepted: true}, nil
			}
			server := servePlane(t, plane, h2, nil)
			tunnel, kernel, store, driver := tunnelFixture(t, server.URL)
			runTunnel(t, tunnel)
			polled, fenced := receive(t, driver.sessions), receive(t, driver.sessions)
			if polled.runID == "released" {
				polled, fenced = fenced, polled
			}
			if polled.runID != "polled" || fenced.runID != "released" {
				t.Fatal("unexpected assignments")
			}
			releaseReady.Store(true)
			polled.emitText("over polling")
			for range 2 {
				result := receive(t, acknowledged)
				if !result.GetAccepted() || result.GetCommandId() != "withdraw-polled" {
					t.Fatalf("poll command result: %v", result)
				}
			}
			if polled.withdraws.Load() != 1 || (h2 && attachCalls.Load() == 0) {
				t.Fatal("expected command dedup and an Attach attempt when HTTP/2 is available")
			}
			eventually(t, "released lease fenced", func() bool {
				run, _ := kernel.GetRun(t.Context(), fenced.runID)
				return run.GetFailure().GetCode() == agentdv1.FailureCode_FAILURE_CODE_FENCING_REJECTED && fenced.forced.Load()
			})
			polled.succeed()
			report := receive(t, completed)
			if report.GetFinalSummary() != "over polling" || report.GetRunId() != polled.runID {
				t.Fatalf("polling completion: %v", report)
			}
			eventually(t, "polling WAL and outbox acknowledged", func() bool {
				last, acked, _ := store.GetStreamCursor(t.Context(), polled.StreamID())
				pending, _ := store.ListPendingTerminals(t.Context(), 32)
				return last == 3 && acked == last && len(pending) == 0
			})
		})
	}
}

func TestTunnelTerminalOutboxRetryAndQuarantine(t *testing.T) {
	for _, tc := range []struct {
		name      string
		errCode   connect.Code
		rawHTTP   int
		fenced    bool
		wantTries int32
	}{
		{name: "transient then accepted", errCode: connect.CodeUnavailable, wantTries: 2},
		{name: "already exists", errCode: connect.CodeAlreadyExists, wantTries: 1},
		{name: "failed precondition", errCode: connect.CodeFailedPrecondition, wantTries: 1},
		{name: "HTTP 409", rawHTTP: http.StatusConflict, wantTries: 1},
		{name: "HTTP 410", rawHTTP: http.StatusGone, wantTries: 1},
		{name: "fenced", fenced: true, wantTries: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var attempts atomic.Int32
			plane := &testPlane{}
			finished := make(chan *agentdv1.CompleteRunRequest, 4)
			plane.complete = func(req *agentdv1.CompleteRunRequest) (*agentdv1.CompleteRunResponse, error) {
				finished <- req
				attempt := attempts.Add(1)
				if tc.fenced {
					return &agentdv1.CompleteRunResponse{Fenced: true}, nil
				}
				if attempt == 1 && tc.errCode != 0 {
					return nil, connect.NewError(tc.errCode, errors.New("test completion failure"))
				}
				return &agentdv1.CompleteRunResponse{Accepted: true}, nil
			}
			server := servePlane(t, plane, true, func(next http.Handler) http.Handler {
				return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
					if tc.rawHTTP != 0 && req.URL.Path == agentdv1connect.ControlPlaneServiceCompleteRunProcedure {
						attempts.Add(1)
						http.Error(w, http.StatusText(tc.rawHTTP), tc.rawHTTP)
						return
					}
					next.ServeHTTP(w, req)
				})
			})
			tunnel, kernel, store, driver := tunnelFixture(t, server.URL)
			assign := claimedRun("report")
			if _, err := kernel.StartRun(t.Context(), assign.GetSpec(), assign.GetLease().GetLeaseEpoch()); err != nil {
				t.Fatal(err)
			}
			session := receive(t, driver.sessions)
			if tc.fenced {
				// Exercise rejection of an outstanding report while the lease is still locally active.
				if err := store.EnqueueTerminal(t.Context(), &agentdv1.CompleteRunRequest{
					RunId: "report", LeaseEpoch: 3, TerminalState: agentdv1.RunState_RUN_STATE_SUCCEEDED,
				}); err != nil {
					t.Fatal(err)
				}
			} else {
				session.succeed()
			}
			runTunnel(t, tunnel)
			eventually(t, "terminal delivery", func() bool {
				if attempts.Load() != tc.wantTries {
					return false
				}
				pending, err := store.ListPendingTerminals(t.Context(), 32)
				if err != nil || len(pending) != 0 {
					return false
				}
				if tc.fenced {
					run, err := kernel.GetRun(t.Context(), "report")
					return err == nil && session.forced.Load() &&
						run.GetFailure().GetCode() == agentdv1.FailureCode_FAILURE_CODE_FENCING_REJECTED
				}
				return true
			})
			if tc.rawHTTP == 0 {
				report := receive(t, finished)
				if report.GetMachineId() != "assigned-machine" || report.GetLeaseEpoch() != 3 {
					t.Fatalf("terminal report identity: %v", report)
				}
			}
			// Wait past the first retry window and confirm permanent outcomes stay retired.
			time.Sleep(450 * time.Millisecond)
			if actual := attempts.Load(); actual != tc.wantTries {
				t.Fatalf("terminal delivery attempts: got %d want %d", actual, tc.wantTries)
			}
		})
	}
}

func TestTunnelResumesWALAfterAttachDisconnectAndProbesAgain(t *testing.T) {
	const records = 205
	disconnected := make(chan struct{})
	var disconnectOnce sync.Once
	var attachCount, polling, failedPushes atomic.Int32
	var recovered atomic.Bool
	var uploadedMu sync.Mutex
	var uploaded []uint64
	plane := &testPlane{}
	plane.attach = func(ctx context.Context, stream *connect.BidiStream[agentdv1.AttachRequest, agentdv1.AttachResponse]) error {
		attempt := attachCount.Add(1)
		hb, err := stream.Receive()
		if err != nil {
			return err
		}
		if attempt == 1 {
			if err := stream.Send(&agentdv1.AttachResponse{Message: &agentdv1.AttachResponse_AssignRun{AssignRun: claimedRun("reconnect")}}); err != nil {
				return err
			}
			select {
			case <-disconnected:
				return connect.NewError(connect.CodeUnavailable, errors.New("simulated disconnect"))
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		if !slices.Contains(hb.GetHeartbeat().GetHeldRunIds(), "reconnect") {
			t.Errorf("reconnected Attach did not report held lease: %v", hb)
		}
		for {
			if err := stream.Send(&agentdv1.AttachResponse{Message: &agentdv1.AttachResponse_Heartbeat{Heartbeat: &agentdv1.HeartbeatResponse{}}}); err != nil {
				return err
			}
			if _, err := stream.Receive(); err != nil {
				return err
			}
		}
	}
	plane.heartbeat = func(hb *agentdv1.HeartbeatRequest) (*agentdv1.HeartbeatResponse, error) {
		if slices.Contains(hb.GetHeldRunIds(), "reconnect") {
			polling.Add(1)
		}
		return &agentdv1.HeartbeatResponse{}, nil
	}
	plane.push = func(req *agentdv1.PushEventsRequest) (*agentdv1.PushEventsResponse, error) {
		if !recovered.Load() {
			failedPushes.Add(1)
			disconnectOnce.Do(func() { close(disconnected) })
			return nil, connect.NewError(connect.CodeUnavailable, errors.New("uploader offline"))
		}
		uploadedMu.Lock()
		defer uploadedMu.Unlock()
		if req.GetStreamId() != "reconnect-stream" || len(req.GetRecords()) > 100 {
			t.Errorf("unexpected batch: stream=%s size=%d", req.GetStreamId(), len(req.GetRecords()))
		}
		for _, env := range req.GetRecords() {
			expected := uint64(len(uploaded) + 1)
			if env.GetSeq() != expected || env.GetSemanticEvent().GetText() != fmt.Sprintf("record %d", expected) {
				t.Errorf("unexpected record at position %d: %v", expected, env)
			}
			uploaded = append(uploaded, env.GetSeq())
		}
		return &agentdv1.PushEventsResponse{AckedSeq: lastSeq(req)}, nil
	}
	server := servePlane(t, plane, true, nil)
	tunnel, _, store, driver := tunnelFixture(t, server.URL)
	runTunnel(t, tunnel)
	session := receive(t, driver.sessions)
	for i := 1; i <= records; i++ {
		session.emitText(fmt.Sprintf("record %d", i))
	}
	eventually(t, "disconnected WAL buffered in SQLite", func() bool {
		latest, acked, _ := store.GetStreamCursor(t.Context(), session.StreamID())
		return latest == records && acked == 0 && polling.Load() > 0 && failedPushes.Load() > 1
	})
	recovered.Store(true)
	eventually(t, "contiguous WAL caught up", func() bool {
		_, acked, _ := store.GetStreamCursor(t.Context(), session.StreamID())
		return acked == records
	})
	uploadedMu.Lock()
	gotCount := len(uploaded)
	uploadedMu.Unlock()
	if gotCount != records {
		t.Fatalf("uploaded %d records, want %d", gotCount, records)
	}
	eventually(t, "Attach reprobe after fallback cooldown", func() bool { return attachCount.Load() > 1 })
}

func TestTunnelFencesOnWALOrRenewalRejection(t *testing.T) {
	for _, source := range []string{"push", "renew"} {
		t.Run(source, func(t *testing.T) {
			var assigned, mayFence atomic.Bool
			plane := &testPlane{leaseTTL: 2}
			plane.claim = func(*agentdv1.ClaimRunsRequest) (*agentdv1.ClaimRunsResponse, error) {
				if assigned.CompareAndSwap(false, true) {
					return &agentdv1.ClaimRunsResponse{Runs: []*agentdv1.ClaimedRun{claimedRun("fenced")}}, nil
				}
				return &agentdv1.ClaimRunsResponse{}, nil
			}
			if source == "push" {
				plane.push = func(*agentdv1.PushEventsRequest) (*agentdv1.PushEventsResponse, error) {
					return &agentdv1.PushEventsResponse{Fenced: true}, nil
				}
			} else {
				plane.renew = func(req *agentdv1.RenewLeaseRequest) (*agentdv1.RenewLeaseResponse, error) {
					return &agentdv1.RenewLeaseResponse{
						Fenced: mayFence.Load(),
						Lease:  &agentdv1.LeaseRef{RunId: req.GetRunId(), LeaseEpoch: req.GetLeaseEpoch()},
					}, nil
				}
			}
			server := servePlane(t, plane, true, nil)
			tunnel, kernel, store, driver := tunnelFixture(t, server.URL)
			runTunnel(t, tunnel)
			session := receive(t, driver.sessions)
			session.emitText("local evidence")
			mayFence.Store(true)
			eventually(t, "fencing rejection", func() bool {
				run, _ := kernel.GetRun(t.Context(), "fenced")
				return run.GetFailure().GetCode() == agentdv1.FailureCode_FAILURE_CODE_FENCING_REJECTED && session.forced.Load()
			})
			held, err := kernel.HeldRunIDs(t.Context())
			if err != nil || len(held) != 0 {
				t.Fatalf("held runs after fencing: %v, %v", held, err)
			}
			records, err := store.ListRecordsAfter(t.Context(), session.StreamID(), 0, 32)
			if err != nil || len(records) < 2 || records[0].GetSemanticEvent().GetText() != "local evidence" {
				t.Fatalf("local WAL after fencing: %v, %v", records, err)
			}
		})
	}
}

func TestTunnelExpiresLeaseWithoutRenewal(t *testing.T) {
	var assigned atomic.Bool
	plane := &testPlane{leaseTTL: 1}
	plane.claim = func(*agentdv1.ClaimRunsRequest) (*agentdv1.ClaimRunsResponse, error) {
		if assigned.CompareAndSwap(false, true) {
			return &agentdv1.ClaimRunsResponse{Runs: []*agentdv1.ClaimedRun{claimedRun("expired")}}, nil
		}
		return &agentdv1.ClaimRunsResponse{}, nil
	}
	plane.renew = func(*agentdv1.RenewLeaseRequest) (*agentdv1.RenewLeaseResponse, error) {
		return nil, connect.NewError(connect.CodeUnavailable, errors.New("renewal unavailable"))
	}
	server := servePlane(t, plane, true, nil)
	tunnel, kernel, _, driver := tunnelFixture(t, server.URL)
	runTunnel(t, tunnel)
	session := receive(t, driver.sessions)
	eventually(t, "unrenewed lease expired", func() bool {
		run, _ := kernel.GetRun(t.Context(), session.runID)
		return session.forced.Load() && run.GetFailure().GetCode() == agentdv1.FailureCode_FAILURE_CODE_FENCING_REJECTED
	})
}

func TestClaimRunsReleaseDoesNotFenceAckedTerminalRun(t *testing.T) {
	var assigned, acked, released atomic.Bool
	plane := &testPlane{}
	plane.claim = func(req *agentdv1.ClaimRunsRequest) (*agentdv1.ClaimRunsResponse, error) {
		if assigned.CompareAndSwap(false, true) {
			return &agentdv1.ClaimRunsResponse{Runs: []*agentdv1.ClaimedRun{claimedRun("acked-done")}}, nil
		}
		if acked.Load() && released.CompareAndSwap(false, true) {
			return &agentdv1.ClaimRunsResponse{ReleaseRunIds: []string{"acked-done"}}, nil
		}
		return &agentdv1.ClaimRunsResponse{}, nil
	}
	plane.complete = func(*agentdv1.CompleteRunRequest) (*agentdv1.CompleteRunResponse, error) {
		acked.Store(true)
		return &agentdv1.CompleteRunResponse{Accepted: true}, nil
	}
	server := servePlane(t, plane, true, nil)
	tunnel, kernel, store, driver := tunnelFixture(t, server.URL)
	runTunnel(t, tunnel)
	session := receive(t, driver.sessions)
	session.emitText("all good")
	session.succeed()
	eventually(t, "terminal acked", func() bool {
		ok, err := store.IsTerminalAcked(t.Context(), "acked-done")
		return err == nil && ok
	})
	eventually(t, "release processed", released.Load)
	time.Sleep(150 * time.Millisecond)
	run, err := kernel.GetRun(t.Context(), "acked-done")
	if err != nil {
		t.Fatal(err)
	}
	if run.GetState() != agentdv1.RunState_RUN_STATE_SUCCEEDED ||
		run.GetFailure().GetCode() == agentdv1.FailureCode_FAILURE_CODE_FENCING_REJECTED {
		t.Fatalf("acked terminal run was retroactively fenced: state=%v failure=%v", run.GetState(), run.GetFailure())
	}
}
