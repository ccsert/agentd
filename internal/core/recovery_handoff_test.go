package core_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type recoveryDiffWorkspace struct {
	runCleanupWorkspace
	diff     *pb.GetRunDiffResponse
	diffErr  error
	diffSeen bool
}

func (w *recoveryDiffWorkspace) Diff(ctx context.Context, workdir string, includePatch bool, maxPatchBytes int) (*pb.GetRunDiffResponse, error) {
	if _, err := os.Stat(workdir); err != nil {
		return nil, err
	}
	if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > 3*time.Second || includePatch || maxPatchBytes != 0 {
		return nil, errors.New("unexpected diff request")
	}
	w.diffSeen = true
	return w.diff, w.diffErr
}

func TestTerminalDiffStatsBeforeCleanup(t *testing.T) {
	const secret = "private-diff-path-credential"
	w := &recoveryDiffWorkspace{
		runCleanupWorkspace: runCleanupWorkspace{hybridWorkspace: hybridWorkspace{mode: docker}, path: t.TempDir()},
		diff:                &pb.GetRunDiffResponse{Dirty: true},
	}
	for i := range 257 {
		w.diff.Files = append(w.diff.Files, &pb.ChangedFile{
			Path: fmt.Sprintf("%s/file-%03d", secret, i), Status: "modified", Additions: 2, Deletions: 1,
		})
	}
	k, st := hybridFixture(t, &hybridDriver{open: func(_ spi.OpenRequest, session *hybridSession) {
		session.events <- testSuccessRecord()
	}}, nil)
	k.Workspaces().MustRegister(w)
	run, err := k.StartRun(t.Context(), &pb.RunSpec{
		RuntimeId: "fake", RunCredentials: map[string]string{"diff": secret}, Workspace: &pb.WorkspaceSpec{
			PluginDriver: w.Name(), BaseRef: "main", RepoUrl: "https://example.test/repo", CleanupPolicy: pb.WorktreeCleanupPolicy_WORKTREE_CLEANUP_POLICY_ALWAYS,
		},
	}, 1)
	if err != nil {
		t.Fatal(err)
	}
	got := waitWaveTerminal(t, k, run)
	summary := got.GetWorkspaceSummary()
	stats := summary.GetDiffStats()
	if !w.diffSeen || len(w.calls) != 1 || summary.GetCheckoutBranch() != "final-branch" || summary.GetHeadSha() != "final-head" ||
		summary.GetBaseRef() != "main" || summary.GetRepoUrl() != "https://example.test/repo" || !stats.GetDirty() ||
		stats.GetFilesChanged() != 257 || stats.GetAdditions() != 514 || stats.GetDeletions() != 257 ||
		!stats.GetTruncated() || len(stats.GetFiles()) != 256 || strings.Contains(stats.GetFiles()[0].GetPath(), secret) {
		t.Fatalf("pre-cleanup workspace summary: %v", summary)
	}
	if _, err := os.Stat(w.path); !os.IsNotExist(err) {
		t.Fatalf("cleanup did not reclaim fixture workspace: %v", err)
	}
	reports, err := st.ListPendingTerminals(t.Context(), 10)
	if err != nil || len(reports) != 1 || reports[0].GetWorkspaceBranch() != "final-branch" ||
		reports[0].GetWorkspaceHeadSha() != "final-head" || !proto.Equal(reports[0].GetWorkspaceSummary(), summary) {
		t.Fatalf("workspace summary absent from completion report: %v, %v", reports, err)
	}
}

func TestStructuredRecoveryHandoff(t *testing.T) {
	const (
		clean     = pb.RecoveryClassification_RECOVERY_CLASSIFICATION_CLEAN_RETRYABLE
		resumable = pb.RecoveryClassification_RECOVERY_CLASSIFICATION_RESUMABLE_SESSION
		dirty     = pb.RecoveryClassification_RECOVERY_CLASSIFICATION_DIRTY_WORKSPACE
		unknown   = pb.RecoveryClassification_RECOVERY_CLASSIFICATION_SIDE_EFFECTS_UNKNOWN
	)
	for _, test := range []struct {
		name, recommendation string
		class                pb.RecoveryClassification
		workdir, missing     bool
		native, unreadable   bool
		dirty, changed       bool
		started, completed   int32
		pending, multiPage   bool
		namedProvider        bool
	}{
		{name: "clean retryable legacy row", class: clean, recommendation: "safe_to_retry"},
		{name: "clean workspace without handle", class: clean, recommendation: "safe_to_retry", workdir: true},
		{name: "resumable with completed tool", class: resumable, recommendation: "resume_or_fork_session", native: true, workdir: true, started: 1, completed: 1, multiPage: true},
		{name: "dirty wins over outstanding tool", class: dirty, recommendation: "inspect_diff_before_retry", workdir: true, dirty: true, changed: true, started: 1, pending: true, namedProvider: true},
		{name: "changed files count as dirty evidence", class: dirty, recommendation: "inspect_diff_before_retry", workdir: true, changed: true},
		{name: "open tool with native handle", class: unknown, recommendation: "reconcile_external_side_effects", native: true, started: 1, pending: true},
		{name: "missing workspace with native handle", class: unknown, recommendation: "reconcile_external_side_effects", missing: true, native: true},
		{name: "unreadable diff with native handle", class: unknown, recommendation: "reconcile_external_side_effects", unreadable: true, workdir: true, native: true},
		{name: "completed tools without native handle", class: unknown, recommendation: "reconcile_external_side_effects", started: 1, completed: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			k, st := hybridFixture(t, &hybridDriver{}, nil)
			ctx := t.Context()
			workspace := &recoveryDiffWorkspace{
				runCleanupWorkspace: runCleanupWorkspace{hybridWorkspace: hybridWorkspace{mode: docker}},
				diff:                &pb.GetRunDiffResponse{Dirty: test.dirty},
			}
			if test.changed {
				workspace.diff.Files = []*pb.ChangedFile{{Path: "changed.txt"}}
			}
			if test.unreadable {
				workspace.diffErr = errors.New("diff unavailable")
			}
			k.Workspaces().MustRegister(workspace)
			rec := spi.RunRecord{RunID: "interrupted", SessionID: "s1", StreamID: "stream", RuntimeID: "fake", LeaseEpoch: 3,
				State: pb.RunState_RUN_STATE_RUNNING, StartedAt: time.Now()}
			if test.workdir {
				rec.Workdir = t.TempDir()
			} else if test.missing {
				rec.Workdir = filepath.Join(t.TempDir(), "missing")
			}
			if test.native {
				rec.NativeSessionHandle = "native-handle"
			}
			if err := st.CreateEventStream(ctx, rec.StreamID, "", rec.RunID, rec.SessionID); err != nil {
				t.Fatal(err)
			}
			if err := st.UpsertRun(ctx, rec); err != nil {
				t.Fatal(err)
			}
			if rec.Workdir != "" {
				summary := &pb.WorkspaceSummary{Mode: docker}
				if test.namedProvider {
					summary.Driver = workspace.Name()
				}
				if err := st.UpsertRunHybridMeta(ctx, spi.RunHybridMeta{RunID: rec.RunID, WorkspaceSummary: summary}); err != nil {
					t.Fatal(err)
				}
			}
			var seq uint64
			appendWAL := func(record *pb.RecordEnvelope) {
				t.Helper()
				seq++
				record.RunId, record.SessionId, record.StreamId, record.Seq = rec.RunID, rec.SessionID, rec.StreamID, seq
				record.ObservedAt = timestamppb.Now()
				if err := st.AppendRecord(ctx, record); err != nil {
					t.Fatal(err)
				}
			}
			if test.started > 0 {
				appendWAL(toolRecord(toolStarted, "tool"))
			}
			appendWAL(interactionRecord(requested, &pb.InteractionRequest{RequestId: "always-resolved"}))
			if test.multiPage {
				for range 202 {
					appendWAL(semantic(text, "test"))
				}
			}
			appendWAL(interactionRecord(resolved, &pb.InteractionRequest{RequestId: "always-resolved"}))
			if test.pending {
				appendWAL(interactionRecord(requested, &pb.InteractionRequest{RequestId: "remaining"}))
			}
			if test.completed > 0 {
				appendWAL(toolRecord(toolCompleted, "tool"))
			}
			if n, err := k.ReconcileInterruptedRuns(ctx); err != nil || n != 1 {
				t.Fatalf("reconcile count %d: %v", n, err)
			}
			got, err := k.GetRun(ctx, rec.RunID)
			if err != nil {
				t.Fatal(err)
			}
			handoff := got.GetRecoveryHandoff()
			previousState := pb.RunState_RUN_STATE_RUNNING
			if test.pending {
				previousState = pb.RunState_RUN_STATE_WAITING_INTERACTION
			}
			details := got.GetFailure().GetDetails()
			if got.GetState() != pb.RunState_RUN_STATE_UNKNOWN_RECONCILING || got.GetLatestSeq() != seq+1 ||
				handoff.GetClassification() != test.class || handoff.GetRecommendation() != test.recommendation ||
				handoff.GetPreviousState() != previousState || handoff.GetHasNativeSessionHandle() != test.native ||
				handoff.GetLastSeq() != seq || handoff.GetWorkspaceExists() != test.workdir || handoff.GetWorkspaceDirty() != test.dirty ||
				(handoff.GetFilesChanged() > 0) != test.changed || handoff.GetToolCallsStarted() != test.started ||
				handoff.GetToolCallsCompleted() != test.completed || handoff.GetPendingInteraction() != test.pending ||
				workspace.diffSeen != test.workdir || details["recovery_classification"] != test.class.String() ||
				details["recommendation"] != test.recommendation || details["workspace_dirty"] != strconv.FormatBool(test.dirty) ||
				details["has_native_session_handle"] != strconv.FormatBool(test.native) || details["open_tool_calls"] != strconv.Itoa(int(test.started-test.completed)) {
				t.Fatalf("unexpected recovery handoff: %v", got)
			}
			reports, err := st.ListPendingTerminals(ctx, 1)
			if err != nil || len(reports) != 1 || !proto.Equal(reports[0].GetRecoveryHandoff(), handoff) {
				t.Fatalf("recovery handoff absent from durable outbox: %v, %v", reports, err)
			}
		})
	}
}
