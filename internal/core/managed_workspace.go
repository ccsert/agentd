package core

import (
	"context"
	"fmt"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func validateManagedWorkspace(spec *pb.RunSpec, origin pb.RunOrigin) error {
	ws := spec.GetWorkspace()
	if context := spec.GetPriorContext(); context != "" {
		if len(context) > 16<<10 || spec.GetPrompt() == "" || spec.GetInputId() == "" || spec.GetForkSession() ||
			spec.GetNativeSessionHandle() != "" || !ws.GetReuseExistingWorktree() ||
			(ws.GetMode() == pb.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE && !ws.GetResumeManagedWorktree()) {
			return policyRejected("prior_context requires a new keyed input in a retained local workspace and is limited to 16 KiB")
		}
	} else if !spec.GetRequireWorkspaceWrite() && !ws.GetResumeManagedWorktree() {
		return nil
	}
	git := ws.GetMode() == pb.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE
	if origin != originLocal || spec.GetCollaborationMode() != localOnly || ws.GetPluginDriver() != "" ||
		(!git && ws.GetMode() != pb.WorkspaceMode_WORKSPACE_MODE_EPHEMERAL) || hasWorkspaceRestore(ws) {
		return policyRejected("a local-only managed workspace is required")
	}
	if ws.GetResumeManagedWorktree() && (!git || !ws.GetReuseExistingWorktree() || ws.GetWorktreePath() == "" ||
		ws.GetLocalPath() == "" || ws.GetCleanupPolicy() != pb.WorktreeCleanupPolicy_WORKTREE_CLEANUP_POLICY_KEEP || ws.GetDeleteBranchOnCleanup()) {
		return policyRejected("managed resume requires the original retained local worktree")
	}
	if spec.GetRequireWorkspaceWrite() && (spec.GetApprovalMode() != "auto" || (git && ws.GetReuseExistingWorktree() && !ws.GetResumeManagedWorktree())) {
		return policyRejected("workspace-write requires auto approval and a managed workspace")
	}
	return nil
}

// Verify the retained inventory under the path lease before transferring
// ownership. The previous run remains the owner if startup fails.
func (k *Kernel) checkRetainedWorktree(ctx context.Context, spec *pb.RunSpec, prepared spi.PreparedWorkspace) error {
	current, err := k.store.GetManagedArtifact(ctx, pathArtifactID(artifactWorktree, prepared.Path))
	if err != nil || !prepared.ManagedWT || current.Status != artifactRetained || !current.Managed ||
		current.Kind != artifactWorktree || current.Path != prepared.Path || current.Driver != prepared.Driver ||
		current.SessionID != spec.GetSessionId() || current.RunID == "" {
		return fmt.Errorf("%w: cannot confirm retained worktree owner", ErrWorkspacePrecondition)
	}
	return nil
}

func supportsGuardedCleanup(provider spi.WorkspaceProvider, meta spi.RunHybridMeta) bool {
	guard, ok := provider.(spi.GuardedWorkspaceCleaner)
	return ok && guard.SupportsGuardedCleanup() && meta.Origin == originLocal && meta.CollaborationMode == localOnly &&
		meta.WorkspaceSummary.GetMode() == pb.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE && meta.WorkspaceSummary.GetManagedWorktree()
}

func (k *Kernel) worktreeActions(ctx context.Context, rec spi.RunRecord, run *pb.RunSummary) bool {
	ws := run.GetWorkspaceSummary()
	if k.workspaces == nil || ws.GetMode() != pb.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE || !ws.GetManagedWorktree() || rec.Workdir == "" {
		return false
	}
	provider, err := k.workspaces.Resolve(&pb.WorkspaceSpec{PluginDriver: ws.GetDriver(), Mode: ws.GetMode()})
	if err != nil || !supportsGuardedCleanup(provider, spi.RunHybridMeta{Origin: run.Origin, CollaborationMode: run.CollaborationMode, WorkspaceSummary: ws}) {
		return false
	}
	if !runtimeTerminalState(rec.State) {
		return true
	}
	current, err := k.store.GetManagedArtifact(ctx, pathArtifactID(artifactWorktree, rec.Workdir))
	if err != nil || !ownsWorktree(current, rec, provider.Name()) {
		return false
	}
	ws.Removed = current.Status == artifactCleaned
	return current.Status == artifactRetained
}
