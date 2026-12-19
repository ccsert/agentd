package core

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

type snapshotCleanupConfig struct {
	enabled bool
	driver  string
}

const snapshotBeforeCleanupKey = "snapshot_before_cleanup"
const snapshotStorageDriverKey = "storage_driver"

func (c snapshotCleanupConfig) metadata() map[string]string {
	if !c.enabled {
		return nil
	}
	metadata := map[string]string{snapshotBeforeCleanupKey: "true"}
	if c.driver != "" {
		metadata[snapshotStorageDriverKey] = c.driver
	}
	return metadata
}

func workspaceSnapshotPolicy(spec *pb.RunSpec, guard *pb.PolicyGuardrails) snapshotCleanupConfig {
	ws := spec.GetWorkspace()
	return snapshotCleanupConfig{
		enabled: ws.GetSnapshotBeforeCleanup() || guard.GetDefaultSnapshotBeforeCleanup() || spec.GetMetadata()[snapshotBeforeCleanupKey] == "true",
		driver:  ws.GetStorageDriver(),
	}
}

func (k *Kernel) cleanupWorkspace(ctx context.Context, provider spi.WorkspaceProvider, rec spi.RunRecord, p spi.PreparedWorkspace, state pb.RunState, snapshot snapshotCleanupConfig, r *Redactor) {
	ctx = context.WithoutCancel(ctx)
	if p.ManagedWT {
		persistCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		k.updateWorktreeStatus(persistCtx, rec.RunID, p.Path, artifactRetained)
		cancel()
	}
	runCleaner, hasRunCleaner := provider.(spi.WorkspaceRunCleaner)
	cleaner, hasCleaner := provider.(spi.WorkspaceCleaner)
	runCleanup := p.ManagedWT && hasRunCleaner
	if !runCleanup && !hasCleaner {
		return
	}
	if runCleanup && p.CleanupPolicy != pb.WorktreeCleanupPolicy_WORKTREE_CLEANUP_POLICY_ALWAYS &&
		(p.CleanupPolicy != pb.WorktreeCleanupPolicy_WORKTREE_CLEANUP_POLICY_ON_SUCCESS || state != pb.RunState_RUN_STATE_SUCCEEDED) {
		return
	}
	if p.ManagedWT && snapshot.enabled {
		snapshotCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
		_, err := k.storage.snapshots.createSnapshot(snapshotCtx, provider, rec,
			&pb.CreateWorkspaceSnapshotRequest{StorageDriver: snapshot.driver}, k.storagePolicy(), r)
		cancel()
		if err != nil {
			slog.Warn("snapshot before workspace cleanup failed; workspace retained", "run_id", rec.RunID)
			return
		}
	}
	cleanupCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var err error
	if runCleanup {
		var result spi.WorkspaceCleanupResult
		result, err = runCleaner.CleanupRunWorkspace(cleanupCtx, rec.SessionID, p, spi.WorkspaceCleanupOptions{DeleteBranch: p.DeleteBranch})
		k.recordWorkspaceRemoval(ctx, rec.RunID, p.Path, result.Cleaned)
	} else {
		err = cleaner.Cleanup(cleanupCtx, rec.SessionID, p)
		if p.ManagedWT && err == nil {
			k.recordWorkspaceRemoval(ctx, rec.RunID, p.Path, false)
		}
	}
	if err != nil {
		slog.Warn("workspace cleanup failed")
	}
}

func (k *Kernel) recordWorkspaceRemoval(ctx context.Context, runID, path string, cleaned bool) {
	if !cleaned {
		if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
			return
		}
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	k.updateWorktreeStatus(ctx, runID, path, artifactCleaned)
}

func (k *Kernel) CleanupRunWorkspace(ctx context.Context, req *pb.CleanupRunWorkspaceRequest) (*pb.CleanupRunWorkspaceResponse, error) {
	runID := req.GetRunId()
	lock := k.runLock(runID)
	lock.Lock()
	defer lock.Unlock()
	provider, rec, meta, err := k.terminalWorkspace(ctx, runID)
	summary := meta.WorkspaceSummary
	var policy *PolicyError
	if !summary.GetManagedWorktree() &&
		(err == nil || (errors.As(err, &policy) && policy.Code == pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION)) {
		return &pb.CleanupRunWorkspaceResponse{Message: "workspace is not managed by agentd"}, nil
	}
	if err != nil {
		return nil, err
	}
	if req.GetRequireUnchanged() && (!supportsGuardedCleanup(provider, meta) || req.GetForce() || req.GetDeleteBranch()) {
		return nil, unsupportedSessionOption("guarded cleanup requires a managed local worktree without force or branch deletion")
	}
	runCleaner, hasRunCleaner := provider.(spi.WorkspaceRunCleaner)
	cleaner, hasCleaner := provider.(spi.WorkspaceCleaner)
	if !hasRunCleaner && !hasCleaner {
		return nil, unsupportedSessionOption("workspace provider does not support cleanup")
	}
	lease, lockErr := k.lockManagedWorkspace(ctx, provider, rec)
	if lockErr == nil {
		defer lease.release()
	} else if !errors.Is(lockErr, ErrWorkspacePrecondition) {
		return nil, lockErr
	}
	current, lookupErr := k.store.GetManagedArtifact(ctx, pathArtifactID(artifactWorktree, rec.Workdir))
	owned := lookupErr == nil && ownsWorktree(current, rec, provider.Name())
	if owned && current.Status == artifactCleaned {
		// A path-based provider may no longer resolve the deleted directory.
		// Do not clean it again, even if something now exists at that path.
		return &pb.CleanupRunWorkspaceResponse{Message: "workspace already cleaned"}, nil
	}
	if lockErr != nil {
		return nil, lockErr
	}
	// Older unkeyed providers can have terminal runs predating the inventory.
	if !owned && (req.GetRequireUnchanged() || !(len(lease.keys) == 0 && errors.Is(lookupErr, spi.ErrManagedArtifactNotFound))) {
		return nil, fmt.Errorf("%w: run does not own the current workspace", ErrWorkspacePrecondition)
	}
	active, _, truncated, err := k.activeArtifactPaths(ctx)
	if err != nil {
		return nil, err
	}
	if truncated || overlapsAnyPath(artifactPathKey(rec.Workdir), active) {
		return nil, workspaceBusyError(rec.Workdir)
	}
	prepared := spi.PreparedWorkspace{
		Driver: summary.GetDriver(), Path: rec.Workdir, Branch: summary.GetCheckoutBranch(),
		HeadSHA: summary.GetHeadSha(), BaseSHA: summary.GetBaseSha(), ShadowGit: summary.GetShadowGit(),
		ManagedWT: true, CleanupPolicy: summary.GetCleanupPolicy(),
	}
	r := k.workspaceRedactor(runID)
	res := &pb.CleanupRunWorkspaceResponse{}
	if req.GetSnapshotBeforeCleanup() || req.GetSnapshotTransfer().GetUploadUrl() != "" {
		snapshot, err := k.storage.snapshots.createSnapshot(ctx, provider, rec, &pb.CreateWorkspaceSnapshotRequest{
			StorageDriver: req.GetStorageDriver(), Transfer: req.GetSnapshotTransfer(),
		}, k.storagePolicy(), r)
		if err != nil {
			return nil, err
		}
		res.Snapshot = snapshotProto(snapshot)
	}
	if hasRunCleaner {
		result, cleanupErr := runCleaner.CleanupRunWorkspace(ctx, rec.SessionID, prepared, spi.WorkspaceCleanupOptions{
			DeleteBranch: req.GetDeleteBranch(), Force: req.GetForce(), RequireUnchanged: req.GetRequireUnchanged(),
		})
		err = cleanupErr
		res.Cleaned, res.BranchDeleted, res.Message = result.Cleaned, result.BranchDeleted, scrub(r, result.Message)
	} else {
		err = cleaner.Cleanup(ctx, rec.SessionID, prepared)
		res.Cleaned = err == nil
	}
	k.recordWorkspaceRemoval(ctx, runID, rec.Workdir, res.Cleaned)
	if err != nil {
		return nil, scrubAgentOpenError(r, err)
	}
	return res, nil
}
