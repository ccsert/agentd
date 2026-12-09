package core_test

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

type slowPrepare struct {
	hybridWorkspace
	started chan struct{}
}

func (slowPrepare) Name() string { return "slow-prepare" }
func (w slowPrepare) Prepare(ctx context.Context, _ string, _ *pb.WorkspaceSpec) (spi.PreparedWorkspace, error) {
	close(w.started)
	<-ctx.Done()
	return spi.PreparedWorkspace{}, ctx.Err()
}

type slowOpen struct {
	hybridDriver
	started, release chan struct{}
}

func (d *slowOpen) OpenSession(ctx context.Context, _ spi.OpenRequest) (spi.RuntimeSession, error) {
	close(d.started)
	<-ctx.Done()
	if d.release != nil {
		<-d.release
	}
	return nil, ctx.Err()
}

func TestShutdownCancelsStartup(t *testing.T) {
	for _, stage := range []string{"prepare", "open", "open ignores shutdown deadline"} {
		t.Run(stage, func(t *testing.T) {
			started := make(chan struct{})
			driver := &slowOpen{started: started}
			st := openRecoveryStore(t, filepath.Join(t.TempDir(), "startup.db"))
			rt := spi.NewRuntimeRegistry()
			rt.MustRegister(driver)
			k := core.NewKernel(rt, spi.NewWorkspaceRegistry(docker), st, nil)
			spec := &pb.RunSpec{RuntimeId: driver.ID()}
			if stage == "prepare" {
				k.Workspaces().MustRegister(slowPrepare{hybridWorkspace{mode: docker}, started})
				spec.Workspace = &pb.WorkspaceSpec{PluginDriver: "slow-prepare"}
			}
			if stage == "open ignores shutdown deadline" {
				driver.release = make(chan struct{})
			}
			startErr := make(chan error, 1)
			go func() { _, err := k.StartRun(t.Context(), spec, 0); startErr <- err }()
			select {
			case <-started:
			case <-time.After(time.Second):
				t.Fatal("startup did not begin")
			}
			ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
			defer cancel()
			err := k.Shutdown(ctx)
			if driver.release != nil {
				close(driver.release)
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("shutdown: %v", err)
				}
			} else if err != nil {
				t.Fatalf("shutdown: %v", err)
			}
			if err := <-startErr; !errors.Is(err, context.Canceled) {
				t.Fatalf("startup: %v", err)
			}
		})
	}
}

func TestScopedTokenRevokedBeforeCompletionHook(t *testing.T) {
	driver := &hybridDriver{}
	k, _ := hybridFixture(t, driver, nil)
	broker := &brokerFixture{closed: make(chan struct{})}
	k.WithAgentBroker(broker).WithLocalEndpoint("unix:///daemon")
	spec := &pb.RunSpec{RuntimeId: driver.ID(), AgentVisibility: siblingRead, WorkspaceGroup: "group"}
	if _, err := k.StartRun(t.Context(), spec, 0); err == nil || !strings.Contains(err.Error(), "requires local_auth") {
		t.Fatalf("unauthenticated scoped admission: %v", err)
	}
	k.WithLocalAuthEnabled(true)
	var token string
	var checked atomic.Bool
	driver.open = func(req spi.OpenRequest, _ *hybridSession) {
		token = req.Spec.GetRunCredentials()[spi.ScopedRunTokenEnv]
	}
	k.WithLifecycleHooks(lifecycleHook{name: "check-token", points: []pb.HookPoint{pb.HookPoint_HOOK_POINT_AFTER_RUN_COMPLETED},
		complete: func(_ *pb.AfterRunCompletedRequest) *pb.AfterRunCompletedResponse {
			if _, ok := k.ValidateScopedToken(token); ok {
				t.Error("token still active during completion hook")
			}
			checked.Store(true)
			return &pb.AfterRunCompletedResponse{}
		},
	})
	if _, err := k.StartRun(t.Context(), spec, 0); err != nil {
		t.Fatal(err)
	}
	ctx, cancel, ok := k.ScopedRequestContext(t.Context(), token)
	defer cancel()
	if !ok {
		t.Fatal("missing scoped request context")
	}
	if err := k.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !checked.Load() || ctx.Err() == nil {
		select {
		case <-ctx.Done():
		case <-time.After(time.Second):
			t.Fatal("scoped request was not cancelled")
		}
		if !checked.Load() {
			t.Fatal("completion hook was not called")
		}
	}
}

func TestSlowWALSubscriberCatchesUpWhileRunIsActive(t *testing.T) {
	k, st, session := openTestRun(t, 0)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	entered, resume := make(chan struct{}), make(chan struct{})
	received := make(chan uint64, 160)
	done := make(chan error, 1)
	go func() {
		done <- k.Subscribe(ctx, session.StreamID(), 0, true, func(rec *pb.RecordEnvelope) error {
			if rec.GetSeq() == 1 {
				close(entered)
				<-resume
			}
			received <- rec.GetSeq()
			return nil
		})
	}()
	record := func() *pb.RecordEnvelope {
		return &pb.RecordEnvelope{Payload: &pb.RecordEnvelope_SemanticEvent{SemanticEvent: &pb.SemanticEvent{
			Kind: pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA, Text: "output",
		}}}
	}
	session.events <- record()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	for range 150 {
		session.events <- record()
	}
	awaitHookCondition(t, func() bool {
		seq, _, err := st.GetStreamCursor(ctx, session.StreamID())
		return err == nil && seq == 151
	})
	close(resume)
	for seq := uint64(1); seq <= 151; seq++ {
		select {
		case got := <-received:
			if got != seq {
				t.Fatalf("received %d, want %d", got, seq)
			}
		case <-ctx.Done():
			t.Fatalf("timed out waiting for seq %d", seq)
		}
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestStartIdempotencyRejectsConflictingSpec(t *testing.T) {
	driver := &hybridDriver{}
	k, _ := hybridFixture(t, driver, nil)
	spec := &pb.RunSpec{RunId: "explicit-run", RuntimeId: driver.ID()}
	first, err := k.StartRun(t.Context(), spec, 0, "request-key")
	if err != nil {
		t.Fatal(err)
	}
	again, err := k.StartRun(t.Context(), spec, 0, "request-key")
	if err != nil || first.GetStreamId() != again.GetStreamId() {
		t.Fatalf("replay: %v / %v", again, err)
	}
	spec.Prompt = "different"
	if _, err := k.StartRun(t.Context(), spec, 0, "request-key"); !errors.Is(err, core.ErrIdempotencyConflict) {
		t.Fatalf("conflicting idempotency key: %v", err)
	}
}

type maintenanceWorkspace struct {
	visibilityWorkspace
	merges    int
	protected bool
}

func (w *maintenanceWorkspace) ApplyMerge(_ context.Context, paths []string, sha, ref string) (*pb.ApplyWorkspaceMergeResponse, error) {
	w.merges++
	if len(paths) != 2 || ref != "base-ref" {
		return nil, errors.New("unexpected merge input")
	}
	return &pb.ApplyWorkspaceMergeResponse{Applied: true, MergedTreeSha: sha}, nil
}

func (w *maintenanceWorkspace) PruneOrphans(_ context.Context, active map[string]struct{}, _ time.Duration, _ bool) (int64, int64, []string, error) {
	key, err := filepath.Abs("/isolated")
	if err != nil {
		key = filepath.Clean("/isolated")
	}
	_, w.protected = active[key]
	return 1, 123, nil, nil
}

func TestWorkspaceMergeAndRunGC(t *testing.T) {
	driver := &hybridDriver{}
	k, st := hybridFixture(t, driver, nil)
	ws := &maintenanceWorkspace{visibilityWorkspace: visibilityWorkspace{hybridWorkspace: hybridWorkspace{mode: docker}}}
	k.Workspaces().MustRegister(ws)
	ctx := t.Context()
	for _, id := range []string{"old", "active"} {
		spec := &pb.RunSpec{RunId: id, RuntimeId: driver.ID(), Workspace: &pb.WorkspaceSpec{PluginDriver: ws.Name()}}
		if _, err := k.StartRun(ctx, spec, 0); err != nil {
			t.Fatal(err)
		}
	}
	req := &pb.ApplyWorkspaceMergeRequest{RunIds: []string{"old", "active"}, TargetBaseRef: "base-ref", IdempotencyKey: "request"}
	if _, err := k.ApplyWorkspaceMerge(ctx, req); !errors.Is(err, core.ErrInvalidSessionRequest) {
		t.Fatalf("missing SHA: %v", err)
	}
	req.ExpectedMergedTreeSha = "merged-tree"
	for range 2 {
		got, err := k.ApplyWorkspaceMerge(ctx, req)
		if err != nil || !got.GetApplied() || got.GetMergedTreeSha() != "merged-tree" {
			t.Fatalf("apply: %v / %v", got, err)
		}
	}
	if ws.merges != 1 {
		t.Fatalf("merge applied %d times", ws.merges)
	}
	req.ExpectedMergedTreeSha = "different-tree"
	if _, err := k.ApplyWorkspaceMerge(ctx, req); !errors.Is(err, core.ErrIdempotencyConflict) {
		t.Fatalf("merge key conflict: %v", err)
	}
	if _, err := k.CancelRun(ctx, "old", "cancel-old", "done", true); err != nil {
		t.Fatal(err)
	}
	old, err := st.GetRun(ctx, "old")
	if err != nil {
		t.Fatal(err)
	}
	then := time.Now().Add(-time.Hour)
	old.CompletedAt = &then
	if err := st.UpsertRun(ctx, old); err != nil {
		t.Fatal(err)
	}
	dry, err := k.RunGC(ctx, &pb.RunGCRequest{OlderThanSeconds: 60, DryRun: true})
	if err != nil || dry.GetDeletedRuns() != 1 || dry.GetDeletedRecords() == 0 {
		t.Fatalf("dry run: %v / %v", dry, err)
	}
	if _, err := st.GetRun(ctx, "old"); err != nil {
		t.Fatal(err)
	}
	result, err := k.RunGC(ctx, &pb.RunGCRequest{OlderThanSeconds: 60, PruneWorktrees: true})
	if err != nil || result.GetDeletedRuns() != 1 || result.GetDeletedRecords() != dry.GetDeletedRecords() ||
		result.GetPrunedWorktrees() != 1 || result.GetFreedBytes() != 123 || !ws.protected {
		t.Fatalf("GC: %v / %v, protected=%v", result, err, ws.protected)
	}
	if _, err := st.GetRun(ctx, "old"); !errors.Is(err, spi.ErrRunNotFound) {
		t.Fatalf("old run still present: %v", err)
	}
	if _, err := st.GetRun(ctx, "active"); err != nil {
		t.Fatal(err)
	}
}

type redactCommandDriver struct{ fakeDriver }

func (d *redactCommandDriver) OpenSession(_ context.Context, _ spi.OpenRequest) (spi.RuntimeSession, error) {
	return &redactCommandSession{fakeSession: &fakeSession{
		events: make(chan *pb.RecordEnvelope, 8), deliverCalls: &atomic.Int32{},
	}}, nil
}

type redactCommandSession struct{ *fakeSession }

const dynamicCommandSecret = "ordinary-fixture-secret"

func (s *redactCommandSession) Deliver(_ context.Context, _ string, actor *pb.ActorRef, cmd *pb.DeliverInputCommand) (*pb.CommandResult, error) {
	if cmd.GetInputId() == "error" {
		return nil, errors.New("driver error: " + dynamicCommandSecret)
	}
	record := semantic(text, "output")
	record.GetSemanticEvent().Sender = actor
	s.events <- record
	return &pb.CommandResult{Failure: &pb.FailureDetail{Message: dynamicCommandSecret, Evidence: dynamicCommandSecret}}, nil
}

func TestCommandAndWALActorRedaction(t *testing.T) {
	st := openRecoveryStore(t, filepath.Join(t.TempDir(), "commands.db"))
	k := newHybridKernel(t, st, nil, &redactCommandDriver{})
	ctx := t.Context()
	run, err := k.StartRun(ctx, &pb.RunSpec{RuntimeId: "fake", RunCredentials: map[string]string{"value": dynamicCommandSecret}}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := k.DeliverInput(ctx, run.GetRunId(), "error-command", nil, &pb.DeliverInputCommand{InputId: "error"}); err == nil || strings.Contains(err.Error(), dynamicCommandSecret) {
		t.Fatalf("unscrubbed driver error: %v", err)
	}
	sender := &pb.ActorRef{ActorId: dynamicCommandSecret, Kind: dynamicCommandSecret, DisplayName: dynamicCommandSecret,
		Metadata: map[string]string{dynamicCommandSecret: "key", "value": dynamicCommandSecret}}
	for range 2 {
		result, err := k.DeliverInput(ctx, run.GetRunId(), dynamicCommandSecret, sender, &pb.DeliverInputCommand{InputId: "receipt"})
		if err != nil || strings.Contains(result.String(), dynamicCommandSecret) {
			t.Fatalf("unscrubbed command receipt: %v / %v", result, err)
		}
	}
	awaitHookCondition(t, func() bool {
		records, err := st.ListRecordsAfter(ctx, run.GetStreamId(), 0, 8)
		if err != nil {
			t.Fatal(err)
		}
		for _, record := range records {
			if actor := record.GetSemanticEvent().GetSender(); actor != nil {
				if strings.Contains(actor.String(), dynamicCommandSecret) {
					t.Fatalf("unscrubbed actor: %v", actor)
				}
				return true
			}
		}
		return false
	})
}
