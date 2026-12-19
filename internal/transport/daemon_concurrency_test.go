package transport_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/store/sqlite"
	"agentd.dev/agentd/internal/transport"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
)

func TestLocalConcurrencyAdmissionAndPersistence(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	t.Setenv("HOME", dir)
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, []byte("# preserved\nlabels:\n  zone: local\nmax_concurrent_runs: 4\n"), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load("desktop", path)
	if err != nil {
		t.Fatal(err)
	}
	_, kernel, _, driver := tunnelFixture(t, "")
	kernel.SetHybridPolicy(core.HybridPolicy{Profile: "desktop", MaxConcurrentRuns: cfg.MaxConcurrentRuns})
	s := transport.NewDaemonServer(cfg, "local", kernel)
	set := func(old, limit int32) error {
		_, err := s.SetLocalConcurrency(ctx, connect.NewRequest(&pb.SetLocalConcurrencyRequest{
			ExpectedMaxConcurrentRuns: old, MaxConcurrentRuns: limit,
		}))
		return err
	}
	if err := set(4, 9); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatal("unauthenticated mutation", err)
	}
	s.WithLocalAuthToken("operator")
	for _, n := range []int32{-1, 0, 65} {
		if err := set(4, n); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Fatal("invalid limit", n, err)
		}
	}
	start := func(id string) error {
		_, err := s.StartRun(ctx, connect.NewRequest(&pb.StartRunRequest{Spec: &pb.RunSpec{RunId: id, RuntimeId: driver.ID()}}))
		return err
	}
	for _, id := range []string{"active", "second"} {
		if err := start(id); err != nil {
			t.Fatal(err)
		}
	}
	if err := set(4, 1); err != nil {
		t.Fatal(err)
	}
	status, err := s.GetStatus(ctx, connect.NewRequest(&pb.GetStatusRequest{SkipRuntimeProbe: true}))
	if err != nil || !status.Msg.CanSetLocalConcurrency || status.Msg.Machine.GetMaxConcurrentRuns() != 1 || status.Msg.ActiveRunCount != 2 {
		t.Fatal("lowering must preserve resident runs", status, err)
	}
	if err := start("over"); err == nil {
		t.Fatal("admitted above limit")
	}
	if err := set(4, 6); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatal("stale update", err)
	}
	var wg sync.WaitGroup
	results := make(chan error, 2)
	for _, n := range []int32{5, 7} {
		wg.Go(func() { results <- set(1, n) })
	}
	wg.Wait()
	first, second := <-results, <-results
	if first != nil {
		first, second = second, first
	}
	if first != nil || connect.CodeOf(second) != connect.CodeAborted {
		t.Fatal(first, second)
	}
	if err := start("admitted"); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		(<-driver.sessions).succeed()
	}
	reloaded, err := config.Load("desktop", path)
	raw, _ := os.ReadFile(path)
	if err != nil || reloaded.MaxConcurrentRuns != kernel.MaxConcurrentRuns() || reloaded.Labels["zone"] != "local" || !strings.Contains(string(raw), "# preserved") {
		t.Fatal("restart mismatch", err)
	}
	t.Setenv("AGENTD_MAX_CONCURRENT_RUNS", "8")
	if err := set(int32(reloaded.MaxConcurrentRuns), 6); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatal("overwrote environment", err)
	}
}

func TestLocalConcurrencyFirstWrite(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	cfg, err := config.Load("desktop", "")
	if err != nil {
		t.Fatal(err)
	}
	if err = cfg.SaveLocalConcurrency(4, 6); err != nil {
		t.Fatal(err)
	}
	again, err := config.Load("desktop", "")
	if err != nil || again.MaxConcurrentRuns != 6 {
		t.Fatal("new profile setting", err)
	}
	if err = cfg.SaveLocalConcurrency(4, 7); err == nil {
		t.Fatal("overwrote concurrent change")
	}
	again.ControlPlaneEndpoint = "https://example.invalid"
	if again.CanSetLocalConcurrency() {
		t.Fatal("allowed enrolled node")
	}
}

type wakeupTestDriver struct {
	mu       sync.Mutex
	sessions map[string]*wakeupTestSession
}

func (d *wakeupTestDriver) ID() string                { return "wakeup-test-driver" }
func (d *wakeupTestDriver) Family() pb.ProtocolFamily { return pb.ProtocolFamily_PROTOCOL_FAMILY_ACP }
func (d *wakeupTestDriver) Source() string            { return "test" }
func (d *wakeupTestDriver) Probe(context.Context, pb.ProbeLevel) (*pb.RuntimeDescriptor, error) {
	return &pb.RuntimeDescriptor{RuntimeId: d.ID(), Installed: true}, nil
}
func (d *wakeupTestDriver) OpenSession(_ context.Context, req spi.OpenRequest) (spi.RuntimeSession, error) {
	id := req.Spec.GetRunId()
	s := &wakeupTestSession{streamID: "stream-" + id, handle: "native-" + id, events: make(chan *pb.RecordEnvelope, 16), closed: make(chan struct{})}
	d.mu.Lock()
	if d.sessions == nil {
		d.sessions = make(map[string]*wakeupTestSession)
	}
	d.sessions[id] = s
	d.mu.Unlock()
	return s, nil
}
func (d *wakeupTestDriver) session(id string) *wakeupTestSession {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.sessions[id]
}

type wakeupTestSession struct {
	streamID string
	handle   string
	events   chan *pb.RecordEnvelope
	closed   chan struct{}
}

func (s *wakeupTestSession) StreamID() string            { return s.streamID }
func (s *wakeupTestSession) NativeSessionHandle() string { return s.handle }
func (s *wakeupTestSession) EffectiveCapabilities() *pb.RuntimeCapabilities {
	return &pb.RuntimeCapabilities{SupportsResume: true}
}
func (s *wakeupTestSession) Events() <-chan *pb.RecordEnvelope      { return s.events }
func (s *wakeupTestSession) Abort(context.Context, string) error    { return nil }
func (s *wakeupTestSession) Withdraw(context.Context, string) error { return nil }
func (s *wakeupTestSession) AnswerInteraction(context.Context, *pb.AnswerInteractionCommand) error {
	return nil
}
func (s *wakeupTestSession) Deliver(context.Context, string, *pb.ActorRef, *pb.DeliverInputCommand) (*pb.CommandResult, error) {
	return &pb.CommandResult{Accepted: true, DeliveryStatus: pb.DeliveryStatus_DELIVERY_STATUS_STARTED}, nil
}
func (s *wakeupTestSession) DeliverModelInput(context.Context, string, *pb.ActorRef, *pb.DeliverInputCommand, *pb.TurnModelOptions) (*pb.CommandResult, error) {
	return &pb.CommandResult{Accepted: true, DeliveryStatus: pb.DeliveryStatus_DELIVERY_STATUS_STARTED}, nil
}
func (s *wakeupTestSession) Close(context.Context, bool) pb.CleanupState {
	select {
	case <-s.closed:
	default:
		close(s.closed)
		close(s.events)
	}
	return pb.CleanupState_CLEANUP_STATE_CONFIRMED
}
func (s *wakeupTestSession) emitTurn(turnID string, kind pb.ControlEventKind, state pb.RunState) {
	s.events <- &pb.RecordEnvelope{
		TurnId:  turnID,
		Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{Kind: kind, RunState: state}},
	}
}

func TestDaemonIdleWakeupReturnsResourceExhaustedAndRetriesCleanly(t *testing.T) {
	ctx := t.Context()
	st, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	drv := &wakeupTestDriver{}
	runtimes := spi.NewRuntimeRegistry()
	runtimes.MustRegister(drv)
	k := core.NewKernel(runtimes, nil, st, nil)
	k.SetHybridPolicy(core.HybridPolicy{Profile: "desktop", MaxConcurrentRuns: 1})
	t.Cleanup(func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = k.Shutdown(shutCtx)
	})
	srv := transport.NewDaemonServer(config.Config{MaxConcurrentRuns: 1}, "local", k)

	waitIdle := func(want int) {
		t.Helper()
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			if k.ActiveRunCount() == want {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatalf("timed out waiting for ActiveRunCount=%d, got %d", want, k.ActiveRunCount())
	}

	if _, err := srv.StartRun(ctx, connect.NewRequest(&pb.StartRunRequest{
		Spec: &pb.RunSpec{RunId: "idle-run", SessionId: "sess-idle", RuntimeId: drv.ID(), Prompt: "first"},
	})); err != nil {
		t.Fatalf("start idle-run: %v", err)
	}
	sIdle := drv.session("idle-run")
	sIdle.emitTurn("t1", pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED, pb.RunState_RUN_STATE_RUNNING)
	sIdle.emitTurn("t1", pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, pb.RunState_RUN_STATE_SUCCEEDED)
	waitIdle(0)

	if _, err := srv.StartRun(ctx, connect.NewRequest(&pb.StartRunRequest{
		Spec: &pb.RunSpec{RunId: "busy-run", SessionId: "sess-busy", RuntimeId: drv.ID(), Prompt: "occupy"},
	})); err != nil {
		t.Fatalf("start busy-run: %v", err)
	}
	sBusy := drv.session("busy-run")
	sBusy.emitTurn("t1", pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED, pb.RunState_RUN_STATE_RUNNING)
	waitIdle(1)

	// Both DeliverInput and DeliverModelInput must fail with ResourceExhausted
	// (distinct from PermissionDenied, CodeInternal, or CodeUnimplemented) so
	// callers recognize a retryable capacity error without triggering resume
	// and can retry with the same command_id once capacity frees up.
	_, err = srv.DeliverInput(ctx, connect.NewRequest(&pb.DeliverInputRequest{
		RunId: "idle-run", CommandId: "cmd-rpc-deliver",
		Input: &pb.DeliverInputCommand{InputId: "in-rpc-deliver", Content: "follow-up", Mode: pb.DeliveryMode_DELIVERY_MODE_AFTER_TURN},
	}))
	if connect.CodeOf(err) != connect.CodeResourceExhausted {
		t.Fatalf("DeliverInput over limit code = %v (%v), want ResourceExhausted", connect.CodeOf(err), err)
	}
	_, err = srv.DeliverModelInput(ctx, connect.NewRequest(&pb.DeliverModelInputRequest{
		RunId: "idle-run", CommandId: "cmd-rpc-model",
		Input:     &pb.DeliverInputCommand{InputId: "in-rpc-model", Content: "switch", Mode: pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE},
		TurnModel: &pb.TurnModelOptions{Model: "model-v2"},
	}))
	if connect.CodeOf(err) != connect.CodeResourceExhausted {
		t.Fatalf("DeliverModelInput over limit code = %v (%v), want ResourceExhausted", connect.CodeOf(err), err)
	}

	// CompleteIfIdle on an actively generating run must return PermissionDenied
	// (distinct from ResourceExhausted capacity rejection) without terminating
	// busy-run or poisoning its command_id.
	_, err = srv.CancelRun(ctx, connect.NewRequest(&pb.CancelRunRequest{
		RunId: "busy-run", CommandId: "cmd-rpc-close-busy", CompleteIfIdle: true, Reason: "close if idle",
	}))
	if connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("CompleteIfIdle on busy run code = %v (%v), want PermissionDenied", connect.CodeOf(err), err)
	}
	if got := k.ActiveRunCount(); got != 1 {
		t.Fatalf("busy-run stopped after rejected CompleteIfIdle: active=%d", got)
	}

	sBusy.emitTurn("t1", pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, pb.RunState_RUN_STATE_SUCCEEDED)
	waitIdle(0)

	// Retrying CompleteIfIdle with the same command_id once busy-run is idle must succeed.
	closeResp, err := srv.CancelRun(ctx, connect.NewRequest(&pb.CancelRunRequest{
		RunId: "busy-run", CommandId: "cmd-rpc-close-busy", CompleteIfIdle: true, Reason: "close if idle",
	}))
	if err != nil || !closeResp.Msg.GetResult().GetAccepted() {
		t.Fatalf("retry CompleteIfIdle after idle failed: resp=%v err=%v", closeResp, err)
	}
	closedBusy, err := k.GetRun(ctx, "busy-run")
	if err != nil || closedBusy.GetState() != pb.RunState_RUN_STATE_SUCCEEDED {
		t.Fatalf("closed busy-run state = %v, %v; want SUCCEEDED", closedBusy, err)
	}

	resp, err := srv.DeliverInput(ctx, connect.NewRequest(&pb.DeliverInputRequest{
		RunId: "idle-run", CommandId: "cmd-rpc-deliver",
		Input: &pb.DeliverInputCommand{InputId: "in-rpc-deliver", Content: "follow-up", Mode: pb.DeliveryMode_DELIVERY_MODE_AFTER_TURN},
	}))
	if err != nil || !resp.Msg.GetResult().GetAccepted() {
		t.Fatalf("retry DeliverInput after slot freed failed: resp=%v err=%v", resp, err)
	}
	sIdle.emitTurn("t2", pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED, pb.RunState_RUN_STATE_RUNNING)
	sIdle.emitTurn("t2", pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, pb.RunState_RUN_STATE_SUCCEEDED)
	waitIdle(0)

	modelResp, err := srv.DeliverModelInput(ctx, connect.NewRequest(&pb.DeliverModelInputRequest{
		RunId: "idle-run", CommandId: "cmd-rpc-model",
		Input:     &pb.DeliverInputCommand{InputId: "in-rpc-model", Content: "switch", Mode: pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE},
		TurnModel: &pb.TurnModelOptions{Model: "model-v2"},
	}))
	if err != nil || !modelResp.Msg.GetResult().GetAccepted() {
		t.Fatalf("retry DeliverModelInput after slot freed failed: resp=%v err=%v", modelResp, err)
	}
}
