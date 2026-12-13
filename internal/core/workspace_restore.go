package core

import (
	"context"
	"fmt"
	"log/slog"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
)

func (k *Kernel) RestoreWorkspaceSnapshot(ctx context.Context, req *pb.RestoreWorkspaceSnapshotRequest) (*pb.RestoreWorkspaceSnapshotResponse, error) {
	ctx, done, err := k.beginStartup(ctx)
	if err != nil {
		return nil, err
	}
	defer done()
	policy, bundle := k.hybridSnapshot()
	r := k.newRedactor()
	lease := &workspaceLease{kernel: k, owner: mustUUIDv7()}
	defer lease.release()
	prepared, provider, rec, err := k.storage.snapshots.restoreWorkspace(ctx, req, &pb.WorkspaceSpec{PluginDriver: req.GetWorkspaceDriver()},
		nil, lease.tryAcquire, originLocal, policy, bundle.GetPolicy(), r)
	if err != nil {
		return nil, err
	}
	if err := k.trackWorktree(ctx, "", "", prepared, artifactRetained, snapshotCleanupConfig{}); err != nil {
		slog.Warn("could not record restored workspace in managed artifact inventory")
	}
	return &pb.RestoreWorkspaceSnapshotResponse{
		ResolvedWorkdir: prepared.Path, Snapshot: snapshotProto(rec),
		WorkspaceSummary: workspaceSummary(&pb.WorkspaceSpec{Mode: provider.Mode()}, prepared, r),
	}, nil
}

func (s *snapshotManager) restoreWorkspace(ctx context.Context, req *pb.RestoreWorkspaceSnapshotRequest, spec *pb.WorkspaceSpec, provider spi.WorkspaceProvider, tryAcquire func(string) <-chan struct{}, origin pb.RunOrigin, policy HybridPolicy, guard *pb.PolicyGuardrails, r *Redactor) (spi.PreparedWorkspace, spi.WorkspaceProvider, spi.WorkspaceSnapshotRecord, error) {
	s.snapshotMu.Lock()
	defer s.snapshotMu.Unlock()
	var rec spi.WorkspaceSnapshotRecord
	var prepared spi.PreparedWorkspace
	var err error
	target := req.GetTransfer()
	if target.GetMaxBytes() < 0 || req.GetSnapshotId() == "" && target.GetDownloadUrl() == "" {
		return prepared, nil, rec, fmt.Errorf("%w: snapshot_id or download_url and nonnegative max_bytes are required", ErrInvalidSessionRequest)
	}
	if req.GetSnapshotId() != "" {
		rec, err = s.inventory.GetWorkspaceSnapshot(ctx, req.GetSnapshotId())
		if err != nil {
			return prepared, nil, rec, err
		}
	}
	if provider == nil {
		provider, err = s.resolveRestoreProvider(spec, rec.WorkspaceDriver)
		if err != nil {
			return prepared, nil, rec, err
		}
	}
	if err := checkWorkspacePolicy(&pb.WorkspaceSpec{Mode: provider.Mode()}, origin, policy, guard, true); err != nil {
		return prepared, nil, rec, err
	}
	snapshotter, ok := provider.(spi.WorkspaceSnapshottable)
	if !ok {
		return prepared, nil, rec, unsupportedSessionOption("workspace provider does not support snapshot restore")
	}
	dst, err := s.restoreDestination(req.GetDestinationPath())
	if err != nil {
		return prepared, nil, rec, err
	}
	destination := proto.CloneOf(spec)
	destination.Mode, destination.WorktreePath, destination.ReuseExistingWorktree = provider.Mode(), dst, false
	destination.LocalPath, destination.RepoUrl = "", ""
	key, err := workspaceWriteKey(ctx, provider, "", destination, r)
	if err != nil {
		return prepared, nil, rec, err
	}
	if tryAcquire(key) != nil {
		return prepared, nil, rec, workspaceBusyError(key)
	}
	if err := s.checkRestoreDestination(ctx, dst); err != nil {
		return prepared, nil, rec, err
	}
	var stage stagedSnapshot
	if target.GetDownloadUrl() != "" {
		if rec.SHA256 != "" && !equalSnapshotSHA(rec.SHA256, target.GetExpectedSha256()) {
			return prepared, nil, rec, policyRejected("download SHA-256 differs from stored snapshot")
		}
		var uri string
		stage, uri, err = s.downloadSnapshot(ctx, target, guard, r)
		if err == nil && rec.SnapshotID == "" {
			rec = spi.WorkspaceSnapshotRecord{StorageDriver: presignedStorageDriver, WorkspaceDriver: provider.Name(),
				ArtifactURI: uri, SizeBytes: stage.size, SHA256: stage.sha}
		}
	} else {
		stage, err = s.openSnapshotArchive(ctx, rec, guard)
	}
	if err != nil {
		return prepared, nil, rec, err
	}
	defer stage.close()
	s.scratch.mu.Lock()
	prepared, err = snapshotter.RestoreSnapshot(ctx, dst, stage.file, spi.SnapshotManifest{
		WorkspaceDriver: rec.WorkspaceDriver, BaseSHA: rec.BaseSHA, HeadSHA: rec.HeadSHA, Branch: rec.Branch,
		ShadowGit: rec.ShadowGit, HasUncommitted: rec.HasUncommitted, Metadata: rec.Metadata,
	}, spi.SnapshotRestoreOptions{Branch: req.GetBranch(), DetachHead: req.GetDetachHead()})
	s.scratch.mu.Unlock()
	if err != nil {
		return prepared, nil, rec, fmt.Errorf("%w: restore snapshot: %w", ErrWorkspacePrecondition, scrubAgentOpenError(r, err))
	}
	if prepared.Path == "" {
		prepared.Path = dst
	}
	prepared.Driver = provider.Name()
	return prepared, provider, rec, nil
}

func (s *snapshotManager) resolveRestoreProvider(spec *pb.WorkspaceSpec, snapshotDriver string) (spi.WorkspaceProvider, error) {
	if s.workspaces == nil {
		return nil, unsupportedSessionOption("workspace registry is unavailable")
	}
	driver := spec.GetPluginDriver()
	if driver == "" && spec.GetMode() == pb.WorkspaceMode_WORKSPACE_MODE_UNSPECIFIED {
		driver = snapshotDriver
	}
	provider, err := s.workspaces.Resolve(&pb.WorkspaceSpec{PluginDriver: driver, Mode: spec.GetMode()})
	if err != nil {
		return nil, unsupportedSessionOption("workspace provider is unavailable")
	}
	return provider, nil
}

func (k *Kernel) checkRestoreDestination(ctx context.Context, path string) error {
	active, _, truncated, err := k.activeArtifactPaths(ctx)
	if err != nil {
		return err
	}
	if truncated || overlapsAnyPath(artifactPathKey(path), active) {
		return fmt.Errorf("%w: restore destination overlaps an active workspace", ErrWorkspacePrecondition)
	}
	return nil
}

func (s *snapshotManager) resolveRunRestoreProvider(ctx context.Context, ws *pb.WorkspaceSpec) (spi.WorkspaceProvider, error) {
	var snapshotDriver string
	if ws.GetPluginDriver() == "" && ws.GetMode() == pb.WorkspaceMode_WORKSPACE_MODE_UNSPECIFIED && ws.GetRestoreSnapshotId() != "" {
		rec, err := s.inventory.GetWorkspaceSnapshot(ctx, ws.GetRestoreSnapshotId())
		if err != nil {
			return nil, err
		}
		snapshotDriver = rec.WorkspaceDriver
	}
	return s.resolveRestoreProvider(ws, snapshotDriver)
}

func hasWorkspaceRestore(ws *pb.WorkspaceSpec) bool {
	return ws.GetRestoreSnapshotId() != "" || ws.GetRestoreTransfer().GetDownloadUrl() != ""
}

func (k *Kernel) resolveRunStartWorkspace(ctx context.Context, ws *pb.WorkspaceSpec, origin pb.RunOrigin, policy HybridPolicy, guard *pb.PolicyGuardrails, r *Redactor) (spi.WorkspaceProvider, error) {
	if hasWorkspaceRestore(ws) {
		provider, err := k.storage.snapshots.resolveRunRestoreProvider(ctx, ws)
		if err != nil {
			return nil, err
		}
		return provider, checkWorkspacePolicy(&pb.WorkspaceSpec{Mode: provider.Mode()}, origin, policy, guard, true)
	}
	if k.workspaces == nil {
		return nil, fmt.Errorf("%w: workspace registry is unavailable", ErrWorkspacePrecondition)
	}
	provider, err := k.workspaces.Resolve(ws)
	if err != nil {
		return nil, fmt.Errorf("%w: resolve workspace provider: %w", ErrWorkspacePrecondition, scrubAgentOpenError(r, err))
	}
	// An implicit default or a driver name alone cannot select a reusable
	// per-session directory. Ordinary worktree providers retain their rules.
	if _, scoped := provider.(spi.WorkspaceSessionWriteKeyer); scoped && ws.GetMode() == pb.WorkspaceMode_WORKSPACE_MODE_UNSPECIFIED {
		ws.ReuseExistingWorktree = false
	}
	ws.Mode = provider.Mode()
	return provider, checkWorkspacePolicy(ws, origin, policy, guard, true)
}

func (k *Kernel) prepareRunWorkspace(ctx context.Context, spec *pb.RunSpec, provider spi.WorkspaceProvider, lease *workspaceLease, origin pb.RunOrigin, policy HybridPolicy, guard *pb.PolicyGuardrails, r *Redactor) (spi.PreparedWorkspace, error) {
	ws := spec.GetWorkspace()
	prepCtx := prepareRepoContext(ctx, spec, r)
	if ws.GetRepoCredentialsRef() != "" {
		defer func() { ws.RepoCredentialsRef = "" }()
	}
	if hasWorkspaceRestore(ws) {
		prepared, _, _, err := k.storage.snapshots.restoreWorkspace(ctx, &pb.RestoreWorkspaceSnapshotRequest{
			SnapshotId: ws.GetRestoreSnapshotId(), Transfer: ws.GetRestoreTransfer(), DestinationPath: ws.GetWorktreePath(),
			Branch: ws.GetCheckoutBranch(), DetachHead: ws.GetDetachHead(),
		}, ws, provider, lease.tryAcquire, origin, policy, guard, r)
		if err != nil {
			return spi.PreparedWorkspace{}, err
		}
		ws.Mode, ws.WorktreePath, ws.ReuseExistingWorktree = provider.Mode(), prepared.Path, true
		ws.RestoreTransfer = nil
		reuse := proto.CloneOf(ws)
		reuse.LocalPath, reuse.RepoUrl, reuse.RestoreSnapshotId = "", "", ""
		confirmed, err := provider.Prepare(ctx, spec.GetSessionId(), reuse)
		if err == nil && artifactPathKey(confirmed.Path) != artifactPathKey(prepared.Path) {
			err = fmt.Errorf("workspace provider did not reuse the restored path")
		}
		if err != nil {
			if trackErr := k.trackWorktree(context.WithoutCancel(ctx), spec.GetRunId(), spec.GetSessionId(), prepared, artifactRetained, workspaceSnapshotPolicy(spec, guard)); trackErr != nil {
				slog.Warn("could not record retained restore after workspace preparation failed")
			}
			return spi.PreparedWorkspace{}, fmt.Errorf("%w: prepare restored workspace: %w", ErrWorkspacePrecondition, scrubAgentOpenError(r, err))
		}
		if ws.GetCleanupPolicy() != pb.WorktreeCleanupPolicy_WORKTREE_CLEANUP_POLICY_UNSPECIFIED {
			prepared.CleanupPolicy = ws.GetCleanupPolicy()
		}
		prepared.DeleteBranch = ws.GetDeleteBranchOnCleanup()
		if confirmed.WriteConflictKey != "" {
			prepared.WriteConflictKey = confirmed.WriteConflictKey
		}
		return prepared, nil
	}
	var prepared spi.PreparedWorkspace
	var err error
	_, scoped := provider.(spi.WorkspaceSessionWriteKeyer)
	if runWorkspace, ok := provider.(spi.RunWorkspaceProvider); ok && !(scoped && ws.GetReuseExistingWorktree()) {
		prepared, err = runWorkspace.PrepareRun(prepCtx, spec.GetRunId(), ws)
	} else {
		prepared, err = provider.Prepare(prepCtx, spec.GetSessionId(), ws)
	}
	if err != nil {
		return spi.PreparedWorkspace{}, fmt.Errorf("%w: prepare workspace via %s: %w", ErrWorkspacePrecondition, provider.Name(), scrubAgentOpenError(r, err))
	}
	if prepared.Driver == "" {
		prepared.Driver = ws.GetPluginDriver()
		if prepared.ManagedWT {
			prepared.Driver = provider.Name()
		}
	}
	return prepared, nil
}
