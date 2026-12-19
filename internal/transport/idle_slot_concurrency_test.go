package transport

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/store/sqlite"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
)

type transportIdleDriver struct {
	mu       sync.Mutex
	sessions map[string]*transportIdleSession
}

func (d *transportIdleDriver) ID() string              { return "transport-idle-driver" }
func (d *transportIdleDriver) Family() pb.ProtocolFamily { return pb.ProtocolFamily_PROTOCOL_FAMILY_ACP }
func (d *transportIdleDriver) Source() string          { return "test" }
func (d *transportIdleDriver) Probe(_ context.Context, _ pb.ProbeLevel) (*pb.RuntimeDescriptor, error) {
	return &pb.RuntimeDescriptor{RuntimeId: d.ID(), Installed: true}, nil
}

func (d *transportIdleDriver) OpenSession(_ context.Context, req spi.OpenRequest) (spi.RuntimeSession, error) {
	id := req.Spec.GetRunId()
	s := &transportIdleSession{
		streamID: "stream-" + id,
		handle:   "native-" + id,
		events:   make(chan *pb.RecordEnvelope, 32),
		closed:   make(chan struct{}),
	}
	d.mu.Lock()
	if d.sessions == nil {
		d.sessions = make(map[string]*transportIdleSession)
	}
	d.sessions[id] = s
	d.mu.Unlock()
	return s, nil
}

func (d *transportIdleDriver) session(id string) *transportIdleSession {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.sessions[id]
}

type transportIdleSession struct {
	streamID string
	handle   string
	events   chan *pb.RecordEnvelope
	closed   chan struct{}
}

func (s *transportIdleSession) StreamID() string            { return s.streamID }
func (s *transportIdleSession) NativeSessionHandle() string { return s.handle }
func (s *transportIdleSession) EffectiveCapabilities() *pb.RuntimeCapabilities {
	return &pb.RuntimeCapabilities{SupportsResume: true}
}
func (s *transportIdleSession) Events() <-chan *pb.RecordEnvelope    { return s.events }
func (s *transportIdleSession) Abort(context.Context, string) error  { return nil }
func (s *transportIdleSession) Withdraw(context.Context, string) error { return nil }
func (s *transportIdleSession) AnswerInteraction(context.Context, *pb.AnswerInteractionCommand) error {
	return nil
}
func (s *transportIdleSession) Deliver(_ context.Context, _ string, _ *pb.ActorRef, _ *pb.DeliverInputCommand) (*pb.CommandResult, error) {
	return &pb.CommandResult{Accepted: true, DeliveryStatus: pb.DeliveryStatus_DELIVERY_STATUS_STARTED}, nil
}
func (s *transportIdleSession) Close(context.Context, bool) pb.CleanupState {
	select {
	case <-s.closed:
	default:
		close(s.closed)
		close(s.events)
	}
	return pb.CleanupState_CLEANUP_STATE_CONFIRMED
}

func (s *transportIdleSession) emitTurn(turnID string, kind pb.ControlEventKind, state pb.RunState) {
	s.events <- &pb.RecordEnvelope{
		TurnId: turnID,
		Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
			Kind: kind, RunState: state,
		}},
	}
}

func waitTransportCondition(t *testing.T, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func TestTransportIdleSlotLoweringAndAdmissionFairness(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	t.Setenv("HOME", dir)
	cfgPath := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(cfgPath, []byte("max_concurrent_runs: 4\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load("desktop", cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	st, err := sqlite.Open(ctx, filepath.Join(dir, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	drv := &transportIdleDriver{}
	runtimes := spi.NewRuntimeRegistry()
	runtimes.MustRegister(drv)
	k := core.NewKernel(runtimes, nil, st, nil)
	k.SetHybridPolicy(core.HybridPolicy{Profile: "desktop", MaxConcurrentRuns: cfg.MaxConcurrentRuns})
	t.Cleanup(func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = k.Shutdown(shutCtx)
	})

	server := NewDaemonServer(cfg, "local", k).WithLocalAuthToken("op-token")
	start := func(id string) error {
		_, err := server.StartRun(ctx, connect.NewRequest(&pb.StartRunRequest{
			Spec: &pb.RunSpec{RunId: id, SessionId: "sess-" + id, RuntimeId: drv.ID(), Prompt: "work " + id},
		}))
		return err
	}
	statusCount := func() (int32, int32) {
		t.Helper()
		resp, err := server.GetStatus(ctx, connect.NewRequest(&pb.GetStatusRequest{SkipRuntimeProbe: true}))
		if err != nil {
			t.Fatalf("GetStatus: %v", err)
		}
		return resp.Msg.GetActiveRunCount(), resp.Msg.GetMachine().GetMaxConcurrentRuns()
	}

	if err := start("r1"); err != nil {
		t.Fatalf("start r1: %v", err)
	}
	if err := start("r2"); err != nil {
		t.Fatalf("start r2: %v", err)
	}
	drv.session("r1").emitTurn("t1", pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED, pb.RunState_RUN_STATE_RUNNING)
	drv.session("r2").emitTurn("t1", pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED, pb.RunState_RUN_STATE_RUNNING)

	// Lower limit from 4 -> 1 while 2 turns are actively generating.
	if _, err := server.SetLocalConcurrency(ctx, connect.NewRequest(&pb.SetLocalConcurrencyRequest{
		ExpectedMaxConcurrentRuns: 4, MaxConcurrentRuns: 1,
	})); err != nil {
		t.Fatalf("lower concurrency: %v", err)
	}
	active, limit := statusCount()
	if active != 2 || limit != 1 {
		t.Fatalf("after lowering: active=%d limit=%d; want 2, 1", active, limit)
	}
	if err := start("r3-blocked-2of1"); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("expected admission rejection at 2/1, got %v", err)
	}

	// Finish r1 -> 1/1: still at limit, so r3 must remain blocked.
	drv.session("r1").emitTurn("t1", pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, pb.RunState_RUN_STATE_SUCCEEDED)
	waitTransportCondition(t, "active drops to 1", func() bool {
		a, _ := statusCount()
		return a == 1
	})
	if err := start("r3-blocked-1of1"); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("expected admission rejection at 1/1, got %v", err)
	}

	// Finish r2 -> 0/1: now r3 must be admitted cleanly while r1/r2 stay intact.
	drv.session("r2").emitTurn("t1", pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, pb.RunState_RUN_STATE_SUCCEEDED)
	waitTransportCondition(t, "active drops to 0", func() bool {
		a, _ := statusCount()
		return a == 0
	})
	if err := start("r3-admitted"); err != nil {
		t.Fatalf("expected r3 admitted at 0/1, got %v", err)
	}
	if active, _ := statusCount(); active != 1 {
		t.Fatalf("after r3 start: active=%d; want 1", active)
	}

	// Explicitly closing idle r1 via CompleteIfIdle must succeed without disrupting r3.
	closeResp, err := server.CancelRun(ctx, connect.NewRequest(&pb.CancelRunRequest{
		RunId: "r1", CommandId: "close-r1", CompleteIfIdle: true, Reason: "release idle",
	}))
	if err != nil || !closeResp.Msg.GetResult().GetAccepted() {
		t.Fatalf("CompleteIfIdle close r1: resp=%v err=%v", closeResp, err)
	}
	r1, err := k.GetRun(ctx, "r1")
	if err != nil || r1.GetState() != pb.RunState_RUN_STATE_SUCCEEDED {
		t.Fatalf("closed idle r1 state = %v, %v; want SUCCEEDED", r1, err)
	}
	if active, _ := statusCount(); active != 1 {
		t.Fatalf("r3 slot disturbed by closing r1: active=%d; want 1", active)
	}
}

// Reproduces P0 finding #2 on the transport/tunnel boundary:
// A remote leased run whose latest turn finished (turnIdle) still holds its
// control-plane lease in HeldRunIds and must still count toward ActiveRunCount
// and ClaimRuns available capacity.
func TestTransportTunnelRemoteIdleRunCountsAgainstHeldAndClaims(t *testing.T) {
	ctx := t.Context()
	st, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	drv := &transportIdleDriver{}
	runtimes := spi.NewRuntimeRegistry()
	runtimes.MustRegister(drv)
	k := core.NewKernel(runtimes, nil, st, nil)
	cfg := config.Config{
		MaxConcurrentRuns:       1,
		MaxRemoteConcurrentRuns: 1,
		RemoteDispatchMode:      config.RemoteDispatchModeAllowAll,
		HeartbeatProbeLevel:     config.HeartbeatProbeLevelNone,
	}
	k.SetHybridPolicy(core.HybridPolicy{
		MaxConcurrentRuns:       cfg.MaxConcurrentRuns,
		MaxRemoteConcurrentRuns: cfg.MaxRemoteConcurrentRuns,
		RemoteDispatchMode:      cfg.RemoteDispatchMode,
	})
	t.Cleanup(func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = k.Shutdown(shutCtx)
	})

	if _, err := k.StartRun(ctx, &pb.RunSpec{
		RunId: "remote-idle", SessionId: "remote-sess", RuntimeId: drv.ID(), Prompt: "assigned task",
	}, 1); err != nil {
		t.Fatalf("start remote-idle: %v", err)
	}
	s := drv.session("remote-idle")
	s.emitTurn("t1", pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED, pb.RunState_RUN_STATE_RUNNING)
	s.emitTurn("t1", pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, pb.RunState_RUN_STATE_SUCCEEDED)
	waitTransportCondition(t, "remote-idle reaches IDLE phase", func() bool {
		info, err := k.GetRun(ctx, "remote-idle")
		return err == nil && info.GetActivity().GetPhase() == pb.SessionPhase_SESSION_PHASE_IDLE
	})

	client := &occupancyClient{}
	pool := &claimPool{starts: make(map[string]*claimStart), queue: make(chan *claimStart, 1)}
	reg := &registration{claims: pool, client: client, machineID: "shared-node", leaseTTL: time.Minute}
	tunnel := NewTunnelClient(cfg, reg.machineID, "", k, st, nil)
	daemon := NewDaemonServer(cfg, reg.machineID, k)

	status, err := daemon.GetStatus(ctx, connect.NewRequest(&pb.GetStatusRequest{SkipRuntimeProbe: true}))
	if err != nil {
		t.Fatal(err)
	}
	if got := status.Msg.GetActiveRunCount(); got != 1 {
		t.Errorf("DaemonServer.GetStatus ActiveRunCount = %d for held remote idle run; want 1", got)
	}
	hb, err := tunnel.heartbeat(ctx, reg)
	if err != nil {
		t.Fatal(err)
	}
	if hb.GetActiveRunCount() != 1 || !slices.Equal(hb.GetHeldRunIds(), []string{"remote-idle"}) {
		t.Errorf("Heartbeat mismatch: active=%d held=%q; want active=1 held=[\"remote-idle\"]",
			hb.GetActiveRunCount(), hb.GetHeldRunIds())
	}
	if err := tunnel.claimRuns(ctx, reg); err != nil {
		t.Fatal(err)
	}
	if client.claim.GetMaxClaims() != 0 {
		t.Errorf("ClaimRuns MaxClaims = %d while remote lease holds 1/1 slot; want 0", client.claim.GetMaxClaims())
	}
}
