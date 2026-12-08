package core

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func cleanupWorkspace(ctx context.Context, provider spi.WorkspaceProvider, sessionID string, p spi.PreparedWorkspace, state pb.RunState) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	var err error
	if cleaner, ok := provider.(spi.WorkspaceRunCleaner); ok && p.ManagedWT {
		if p.CleanupPolicy == pb.WorktreeCleanupPolicy_WORKTREE_CLEANUP_POLICY_ALWAYS ||
			(p.CleanupPolicy == pb.WorktreeCleanupPolicy_WORKTREE_CLEANUP_POLICY_ON_SUCCESS && state == pb.RunState_RUN_STATE_SUCCEEDED) {
			_, err = cleaner.CleanupRunWorkspace(ctx, sessionID, p, spi.WorkspaceCleanupOptions{DeleteBranch: p.DeleteBranch})
		}
	} else if cleaner, ok := provider.(spi.WorkspaceCleaner); ok {
		err = cleaner.Cleanup(ctx, sessionID, p)
	}
	if err != nil {
		slog.Warn("workspace cleanup failed")
	}
}

func (k *Kernel) CleanupRunWorkspace(ctx context.Context, req *pb.CleanupRunWorkspaceRequest) (*pb.CleanupRunWorkspaceResponse, error) {
	runID := req.GetRunId()
	if strings.TrimSpace(runID) == "" {
		return nil, fmt.Errorf("%w: run_id is required", ErrInvalidSessionRequest)
	}
	lock := k.runLock(runID)
	lock.Lock()
	defer lock.Unlock()
	activeError := fmt.Errorf("%w: cannot clean up workspace while run is active", ErrWorkspacePrecondition)
	if k.activeRun(runID) != nil {
		return nil, activeError
	}
	provider, rec, meta, err := k.resolveRunWorkspace(ctx, runID)
	if rec.RunID != "" && !runtimeTerminalState(rec.State) {
		return nil, activeError
	}
	summary := meta.WorkspaceSummary
	var policy *PolicyError
	if !summary.GetManagedWorktree() &&
		(err == nil || (errors.As(err, &policy) && policy.Code == pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION)) {
		return &pb.CleanupRunWorkspaceResponse{Message: "workspace is not managed by agentd"}, nil
	}
	if err != nil {
		return nil, err
	}
	prepared := spi.PreparedWorkspace{
		Driver: summary.GetDriver(), Path: rec.Workdir, Branch: summary.GetCheckoutBranch(),
		HeadSHA: summary.GetHeadSha(), BaseSHA: summary.GetBaseSha(), ShadowGit: summary.GetShadowGit(),
		ManagedWT: true, CleanupPolicy: summary.GetCleanupPolicy(),
	}
	r := k.workspaceRedactor(runID)
	switch cleaner := provider.(type) {
	case spi.WorkspaceRunCleaner:
		result, err := cleaner.CleanupRunWorkspace(ctx, rec.SessionID, prepared, spi.WorkspaceCleanupOptions{
			DeleteBranch: req.GetDeleteBranch(), Force: req.GetForce(),
		})
		if err != nil {
			return nil, scrubAgentOpenError(r, err)
		}
		return &pb.CleanupRunWorkspaceResponse{Cleaned: result.Cleaned, BranchDeleted: result.BranchDeleted, Message: scrub(r, result.Message)}, nil
	case spi.WorkspaceCleaner:
		if err := cleaner.Cleanup(ctx, rec.SessionID, prepared); err != nil {
			return nil, scrubAgentOpenError(r, err)
		}
		return &pb.CleanupRunWorkspaceResponse{Cleaned: true}, nil
	default:
		return nil, unsupportedSessionOption("workspace provider does not support cleanup")
	}
}
