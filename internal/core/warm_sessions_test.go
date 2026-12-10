package core_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/store/sqlite"
	"agentd.dev/agentd/internal/workspaces/ephemeral"
	"agentd.dev/agentd/internal/workspaces/localdir"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

type warmTestDriver struct {
	persistentTurnDriver
	opened []*warmTestSession
}

type warmTestSession struct {
	persistentTurnSession
	parked    bool
	forced    bool
	recreated int
}

func (*warmTestDriver) SupportsWarmReuse() bool { return true }
func (d *warmTestDriver) OpenSession(ctx context.Context, req spi.OpenRequest) (spi.RuntimeSession, error) {
	raw, err := d.persistentTurnDriver.OpenSession(ctx, req)
	if err != nil {
		return nil, err
	}
	s := &warmTestSession{persistentTurnSession: *raw.(*persistentTurnSession)}
	d.opened = append(d.opened, s)
	s.emitTurn(req)
	return s, nil
}
func (s *warmTestSession) ParkForReuse() bool {
	s.parked = true
	close(s.events)
	return true
}
func (s *warmTestSession) ResumeWarm(_ context.Context, req spi.OpenRequest) error {
	s.parked = false
	s.recreated++
	s.events = make(chan *pb.RecordEnvelope, 32)
	s.emitTurn(req)
	return nil
}
func (s *warmTestSession) Close(_ context.Context, force bool) pb.CleanupState {
	s.forced = force
	if !s.parked {
		close(s.events)
	}
	close(s.closed)
	return pb.CleanupState_CLEANUP_STATE_CONFIRMED
}
func (s *warmTestSession) emitTurn(req spi.OpenRequest) {
	secret := "fixture-key-" + req.Spec.GetRunId()
	req.Host.RegisterSecret(secret)
	s.events <- &pb.RecordEnvelope{Payload: &pb.RecordEnvelope_SemanticEvent{SemanticEvent: &pb.SemanticEvent{
		Kind: pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA, Text: secret,
	}}}
	s.events <- &pb.RecordEnvelope{Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
		Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, RunState: pb.RunState_RUN_STATE_SUCCEEDED,
	}}}
}

func warmTestKernel(t *testing.T) (*core.Kernel, *warmTestDriver, string) {
	t.Helper()
	dir := t.TempDir()
	store, err := sqlite.Open(t.Context(), filepath.Join(dir, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	driver := &warmTestDriver{}
	runtimes := spi.NewRuntimeRegistry()
	runtimes.MustRegister(driver)
	workspaces := spi.NewWorkspaceRegistry(pb.WorkspaceMode_WORKSPACE_MODE_LOCAL_DIR)
	workspaces.MustRegister(localdir.New([]string{dir}))
	k := core.NewKernel(runtimes, workspaces, store, nil)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := k.Shutdown(ctx); err != nil {
			t.Error(err)
		}
	})
	return k, driver, dir
}

func runWarmFixture(t *testing.T, k *core.Kernel, dir, id, session, handle, model string, ttl int32) *pb.GetRunResponse {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	started, err := k.StartRun(ctx, &pb.RunSpec{
		RunId: id, SessionId: session, RuntimeId: "persistent-turn", Model: model, NativeSessionHandle: handle,
		CloseAfterTurn: true, WarmIdleSeconds: ttl, Workspace: &pb.WorkspaceSpec{Mode: pb.WorkspaceMode_WORKSPACE_MODE_LOCAL_DIR, LocalPath: dir},
	}, 0)
	if err != nil {
		t.Fatal(err)
	}
	var seq uint64
	var scrubbed bool
	err = k.Subscribe(ctx, started.GetStreamId(), 0, true, func(rec *pb.RecordEnvelope) error {
		seq++
		if rec.GetSeq() != seq || rec.GetRunId() != id || rec.GetStreamId() != started.GetStreamId() {
			t.Fatalf("mixed WAL record %v", rec)
		}
		if text := rec.GetSemanticEvent().GetText(); text != "" {
			scrubbed = text == "[REDACTED]"
			if strings.Contains(text, "fixture-key-") {
				t.Error("registered key reached WAL")
			}
		}
		return nil
	})
	if err != nil || !scrubbed {
		t.Fatalf("subscribe: %v, scrubbed=%v", err, scrubbed)
	}
	run, err := k.GetRun(ctx, id)
	if err != nil || run.GetState() != pb.RunState_RUN_STATE_SUCCEEDED || k.ActiveRunCount() != 0 {
		t.Fatalf("terminal: %v, %v, active=%d", run, err, k.ActiveRunCount())
	}
	return run
}

func TestWarmReuseSeparatesWALAndEvictsMismatchedFingerprint(t *testing.T) {
	k, d, dir := warmTestKernel(t)
	first := runWarmFixture(t, k, dir, "first", "session", "", "model-1", 60)
	second := runWarmFixture(t, k, dir, "second", "session", first.GetNativeSessionHandle(), "model-1", 60)
	if first.GetCleanupState() != pb.CleanupState_CLEANUP_STATE_DEFERRED ||
		second.GetCleanupState() != pb.CleanupState_CLEANUP_STATE_DEFERRED ||
		first.GetStreamId() == second.GetStreamId() || len(d.opened) != 1 || d.opened[0].recreated != 1 {
		t.Fatalf("expected reused session with fresh WAL, opened=%d", len(d.opened))
	}
	runWarmFixture(t, k, dir, "next", "session", first.GetNativeSessionHandle(), "model-2", 60)
	if len(d.opened) != 2 {
		t.Fatalf("model change did not reopen: %d", len(d.opened))
	}
	waitWarmClosed(t, d.opened[0])
}

func TestWarmPoolTTLAndShutdown(t *testing.T) {
	k, d, dir := warmTestKernel(t)
	runWarmFixture(t, k, dir, "expiring", "short", "", "", 1)
	waitWarmClosed(t, d.opened[0])
	for i := 0; i < 5; i++ {
		id := fmt.Sprintf("lru-%d", i)
		runWarmFixture(t, k, dir, id, id, "", "", 60)
	}
	waitWarmClosed(t, d.opened[1])
	for _, s := range d.opened[2:] {
		select {
		case <-s.closed:
			t.Fatal("pool evicted more than the oldest entry")
		default:
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := k.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	for _, s := range d.opened[2:] {
		waitWarmClosed(t, s)
	}
}

func waitWarmClosed(t *testing.T, s *warmTestSession) {
	t.Helper()
	select {
	case <-s.closed:
		if !s.forced {
			t.Fatal("warm eviction did not force process cleanup")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("warm session was not closed")
	}
}

func TestWarmOptInPreservesEphemeralWorkspaceCleanup(t *testing.T) {
	k, d, dir := warmTestKernel(t)
	scratch := filepath.Join(dir, "scratch")
	k.Workspaces().MustRegister(ephemeral.New(scratch))
	id := "ephemeral-workspace"
	run, err := k.StartRun(t.Context(), &pb.RunSpec{RunId: id, RuntimeId: d.ID(),
		WarmIdleSeconds: 60, CloseAfterTurn: true,
		Workspace: &pb.WorkspaceSpec{Mode: pb.WorkspaceMode_WORKSPACE_MODE_EPHEMERAL},
	}, 0)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := k.Subscribe(ctx, run.GetStreamId(), 0, true, func(*pb.RecordEnvelope) error { return nil }); err != nil {
		t.Fatal(err)
	}
	status, err := k.GetRun(ctx, id)
	if err != nil || status.GetCleanupState() != pb.CleanupState_CLEANUP_STATE_CONFIRMED {
		t.Fatalf("ephemeral cleanup = %v, %v", status, err)
	}
	if _, err := os.Stat(filepath.Join(scratch, "ephemeral", id)); !os.IsNotExist(err) {
		t.Fatalf("run directory still exists: %v", err)
	}
	select {
	case <-d.opened[0].closed:
	default:
		t.Fatal("ephemeral workspace session was parked")
	}
}
