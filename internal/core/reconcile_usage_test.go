package core_test

import (
	"path/filepath"
	"testing"
	"time"

	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/store/sqlite"
	"agentd.dev/agentd/internal/workspaces/ephemeral"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
)

func recoveryControl(kind pb.ControlEventKind, usage *pb.UsageMetrics) *pb.RecordEnvelope {
	return &pb.RecordEnvelope{Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{Kind: kind, Usage: usage}}}
}

// Persist only the records emitted before termination. Reopening SQLite with a
// fresh kernel reproduces a daemon exit before FinishRun commits its terminal.
func stageInterrupted(t *testing.T, store *sqlite.Store, id string, epoch int64, records ...*pb.RecordEnvelope) spi.RunRecord {
	t.Helper()
	ctx := t.Context()
	run := spi.RunRecord{RunID: id, SessionID: "session-" + id, StreamID: "stream-" + id, RuntimeID: "fake", LeaseEpoch: epoch, State: pb.RunState_RUN_STATE_RUNNING, StartedAt: time.Now().UTC()}
	if err := store.CreateEventStream(ctx, run.StreamID, "", run.RunID, run.SessionID); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertRun(ctx, run); err != nil {
		t.Fatal(err)
	}
	for i, record := range records {
		record.RunId, record.StreamId, record.SessionId, record.Seq = run.RunID, run.StreamID, run.SessionID, uint64(i+1)
	}
	for len(records) > 0 {
		n := min(200, len(records))
		if err := store.AppendRecords(ctx, records[:n]); err != nil {
			t.Fatal(err)
		}
		records = records[n:]
	}
	return run
}

func TestRecoveryRestoresObservedUsage(t *testing.T) {
	const reported = pb.ControlEventKind_CONTROL_EVENT_KIND_USAGE_REPORTED
	const cumulative = pb.UsageScope_USAGE_SCOPE_CUMULATIVE
	const delta = pb.UsageScope_USAGE_SCOPE_DELTA
	ctx := t.Context()
	db := filepath.Join(t.TempDir(), "state.db")
	st := openRecoveryStore(t, db)
	first := &pb.UsageMetrics{
		InputTokens: 13, OutputTokens: 5, ReasoningTokens: 2, ContextWindowTokens: 8192, ContextUsedTokens: 35,
		Source: pb.UsageSource_USAGE_SOURCE_RUNTIME_REPORTED, Scope: cumulative, Complete: true, ModelId: "fixture", ProviderId: "source",
	}
	next := &pb.UsageMetrics{Scope: delta, InputTokens: 8, OutputTokens: 3, CacheReadTokens: 6, ContextUsedTokens: 44}
	accumulated := proto.CloneOf(first)
	accumulated.InputTokens, accumulated.OutputTokens, accumulated.CacheReadTokens, accumulated.ContextUsedTokens = 21, 8, 6, 44
	accumulated.Complete = false
	partial := proto.CloneOf(first)
	partial.Complete = false
	remote := stageInterrupted(t, st, "remote", 17, recoveryControl(reported, first), recoveryControl(reported, next))
	stageInterrupted(t, st, "complete", 0, recoveryControl(pb.ControlEventKind_CONTROL_EVENT_KIND_RUNTIME_ENDED, first))
	stageInterrupted(t, st, "next-turn", 0, recoveryControl(reported, first), recoveryControl(pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED, nil))
	child := recoveryControl(reported, &pb.UsageMetrics{Complete: true, ModelId: "child", ContextWindowTokens: 999})
	child.AgentPath = []string{"nested"}
	stageInterrupted(t, st, "child-last", 0, recoveryControl(reported, partial), child)
	stageInterrupted(t, st, "zero", 0, recoveryControl(reported, &pb.UsageMetrics{}))
	stageInterrupted(t, st, "absent", 0, semantic(text, "pending"))
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	expected := map[string]*pb.UsageMetrics{"child-last": partial, "remote": accumulated, "complete": first, "next-turn": partial, "zero": {}, "absent": nil}
	for attempt := range 2 {
		store := openRecoveryStore(t, db)
		k := openRecoveryKernel(t, store, nil)
		wantCount := len(expected)
		if attempt > 0 {
			wantCount = 0
		}
		if n, err := k.ReconcileInterruptedRuns(ctx); err != nil || n != wantCount {
			t.Fatalf("recovered %d, expected %d: %v", n, wantCount, err)
		}
		if ids, err := k.HeldRunIDs(ctx); err != nil || len(ids) != 0 {
			t.Fatalf("stale leases: %v %v", ids, err)
		}
		page, err := k.ListRuns(ctx, &pb.ListRunsRequest{})
		if err != nil || len(page.GetRuns()) != len(expected) {
			t.Fatalf("listed %d: %v", len(page.GetRuns()), err)
		}
		for _, entry := range page.GetRuns() {
			id := entry.GetRunId()
			run, err := k.GetRun(ctx, id)
			if err != nil || run.GetState() != pb.RunState_RUN_STATE_UNKNOWN_RECONCILING || run.GetFailure().GetCode() != pb.FailureCode_FAILURE_CODE_RESUME_UNSAFE {
				t.Fatalf("run %s invalid outcome %v: %v", id, run, err)
			}
			want := expected[id]
			if !proto.Equal(entry.GetUsage(), want) || !proto.Equal(run.GetUsage(), want) {
				t.Errorf("reopen %d run %s usage %v, want %v", attempt, id, run.GetUsage(), want)
			}
		}
		tail, err := store.ListRecordsAfter(ctx, remote.StreamID, 2, 5)
		if err != nil || len(tail) != 1 || tail[0].GetSeq() != 3 || !proto.Equal(tail[0].GetControlEvent().GetUsage(), accumulated) {
			t.Errorf("terminal lost usage or was duplicated, records=%v err=%v", len(tail), err)
		}
		if attempt == 0 {
			if err := store.AdvanceAckedSeq(ctx, remote.StreamID, 2); err != nil {
				t.Fatal(err)
			}
			if rows, err := store.ListReadyTerminalAttempts(ctx, 10); err != nil || len(rows) != 0 {
				t.Fatal("completion was ready before the terminal WAL acknowledgement")
			}
			if err := store.AdvanceAckedSeq(ctx, remote.StreamID, 3); err != nil {
				t.Fatal(err)
			}
		}
		rows, err := store.ListReadyTerminalAttempts(ctx, 10)
		if err != nil || len(rows) != 1 || rows[0].Request.GetLeaseEpoch() != remote.LeaseEpoch || !proto.Equal(rows[0].Request.GetUsage(), accumulated) {
			t.Errorf("durable completion lost usage or original lease epoch: %v", err)
		}
		if err := k.Shutdown(ctx); err != nil {
			t.Fatal(err)
		}
		if err := store.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestRecoveryKeepsLongStreamTail(t *testing.T) {
	ctx := t.Context()
	st := openRecoveryStore(t, filepath.Join(t.TempDir(), "state.db"))
	const reported = pb.ControlEventKind_CONTROL_EVENT_KIND_USAGE_REPORTED
	usage := &pb.UsageMetrics{Scope: pb.UsageScope_USAGE_SCOPE_DELTA, InputTokens: 5, OutputTokens: 3}
	records := make([]*pb.RecordEnvelope, 10004)
	for i := range records {
		records[i] = semantic(input, "filler")
	}
	records[0] = recoveryControl(reported, usage)
	records[1] = interactionRecord(requested, &pb.InteractionRequest{RequestId: "old"})
	records[2] = semantic(text, "earlier turn")
	records[10000] = interactionRecord(resolved, &pb.InteractionRequest{RequestId: "old"})
	records[10001] = recoveryControl(pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED, nil)
	records[10002] = semantic(text, "latest turn")
	records[10003] = recoveryControl(reported, usage)
	run := stageInterrupted(t, st, "long", 1, records...)
	k := openRecoveryKernel(t, st, nil)
	start := time.Now()
	count, err := k.ReconcileInterruptedRuns(ctx)
	t.Logf("reconciliation of %d persisted records took %s", len(records), time.Since(start))
	if count != 1 || err != nil {
		t.Fatalf("reconcile %d: %v", count, err)
	}
	got, err := k.GetRun(ctx, run.RunID)
	h := got.GetRecoveryHandoff()
	if err != nil || got.GetLatestSeq() != 10005 || h.GetPendingInteraction() || h.GetLastAssistantExcerpt() != "latest turn" ||
		got.GetUsage().GetInputTokens() != 10 || got.GetUsage().GetOutputTokens() != 6 || got.GetUsage().GetComplete() {
		t.Fatalf("incorrect recovery: usage=%v handoff=%v error=%v", got.GetUsage(), h, err)
	}
}

func TestRecoveryMatchesOpenToolByID(t *testing.T) {
	st := openRecoveryStore(t, filepath.Join(t.TempDir(), "state.db"))
	run := stageInterrupted(t, st, "partial-tools", 1, toolRecord(toolStarted, "open"), toolRecord(toolCompleted, "different"))
	run.NativeSessionHandle = "native"
	if err := st.UpsertRun(t.Context(), run); err != nil {
		t.Fatal(err)
	}
	k := openRecoveryKernel(t, st, nil)
	if count, err := k.ReconcileInterruptedRuns(t.Context()); err != nil || count != 1 {
		t.Fatalf("reconcile %d: %v", count, err)
	}
	got, err := k.GetRun(t.Context(), run.RunID)
	if err != nil || got.GetFailure().GetDetails()["open_tool_calls"] != "1" ||
		got.GetRecoveryHandoff().GetClassification() != pb.RecoveryClassification_RECOVERY_CLASSIFICATION_SIDE_EFFECTS_UNKNOWN {
		t.Fatalf("outstanding tool lost in handoff: %v %v", got.GetRecoveryHandoff(), err)
	}
}

func TestRecoveryRetainsSessionForExplicitReuse(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	scratch, db := filepath.Join(root, "scratch"), filepath.Join(root, "state.db")
	const runtimeEnded = pb.ControlEventKind_CONTROL_EVENT_KIND_RUNTIME_ENDED
	usage := &pb.UsageMetrics{InputTokens: 17, OutputTokens: 6}
	before := openRecoveryStore(t, db)
	previous := stageInterrupted(t, before, "interrupted", 29, semantic(text, "before crash"), recoveryControl(runtimeEnded, usage))
	next := sessionWorkspaceSpec("new-turn")
	next.SessionId = previous.SessionID
	workspace, err := ephemeral.New(scratch).Prepare(ctx, previous.SessionID, next.Workspace)
	if err != nil {
		t.Fatal(err)
	}
	writeSnapshotFixture(t, workspace.Path, "preserved files")
	previous.Workdir = workspace.Path
	if err := before.UpsertRun(ctx, previous); err != nil {
		t.Fatal(err)
	}
	if err := before.UpsertRunHybridMeta(ctx, spi.RunHybridMeta{RunID: previous.RunID, Origin: remote, WorkspaceSummary: &pb.WorkspaceSummary{
		Mode: next.Workspace.Mode, Driver: workspace.Driver, ManagedWorktree: true,
	}}); err != nil {
		t.Fatal(err)
	}
	if err := before.Close(); err != nil {
		t.Fatal(err)
	}

	after := openRecoveryStore(t, db)
	k := newHybridKernel(t, after, nil, &hybridDriver{}).WithStorage(core.StorageConfig{ScratchDir: scratch})
	if err := k.Workspaces().Upsert(ephemeral.New(scratch)); err != nil {
		t.Fatal(err)
	}
	if count, err := k.ReconcileInterruptedRuns(ctx); err != nil || count != 1 {
		t.Fatalf("recovered %d: %v", count, err)
	}
	if _, err := k.ReconcileScratch(ctx); err != nil {
		t.Fatal(err)
	}
	old, err := k.GetRun(ctx, previous.RunID)
	if err != nil || old.GetLatestSeq() != 3 || !proto.Equal(old.GetUsage(), usage) ||
		!old.GetRecoveryHandoff().GetWorkspaceExists() || old.GetState() != pb.RunState_RUN_STATE_UNKNOWN_RECONCILING {
		t.Fatalf("unexpected recovered run: %v %v", old, err)
	}
	current, path := startSessionWorkspace(t, k, next)
	if path != workspace.Path || current.GetStreamId() == previous.StreamID {
		t.Fatal("unexpected workspace or stream after restart")
	}
	assertSnapshotContents(t, path, "preserved files")
	if ids, err := k.HeldRunIDs(ctx); err != nil || len(ids) != 1 || ids[0] != current.GetRunId() {
		t.Fatalf("unexpected leases: %v %v", ids, err)
	}
	if count, err := k.ReconcileInterruptedRuns(ctx); err != nil || count != 0 {
		t.Fatalf("reconciled live Run: %d %v", count, err)
	}
	assertSnapshotContents(t, path, "preserved files")
}
