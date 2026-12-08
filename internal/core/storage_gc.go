package core

import (
	"context"
	"errors"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func (k *Kernel) pruneStorage(ctx context.Context, req *pb.RunGCRequest, age time.Duration, result *pb.RunGCResponse) error {
	now := time.Now()
	cutoff := now.Add(-age)
	dry := req.GetDryRun()
	if err := k.pruneSnapshots(ctx, now, dry, result); err != nil {
		return err
	}
	active, busy, truncated, err := k.activeArtifactPaths(ctx)
	if err != nil {
		return err
	}
	if truncated {
		result.Warnings = append(result.Warnings, "active workspace list reached its limit")
		return nil
	}
	result.FreedBytes += k.pruneSnapshotImports(now.Add(-max(age, 30*time.Minute)), dry)
	_, freed, err := k.sweepScratch(ctx, cutoff, dry, busy, active)
	result.FreedBytes += freed
	if err != nil {
		result.Warnings = append(result.Warnings, "scratch pruning incomplete")
	}
	if !req.GetPruneWorktrees() || k.workspaces == nil {
		return ctx.Err()
	}
	protected, err := k.pruneTrackedWorktrees(ctx, active, cutoff, dry, result)
	if err != nil {
		return err
	}
	if protected == nil {
		return nil
	}
	for path := range active {
		protected[path] = struct{}{}
	}
	return k.pruneProviderWorktrees(ctx, protected, age, dry, result)
}

func (k *Kernel) pruneSnapshotImports(cutoff time.Time, dry bool) int64 {
	k.storage.importsMu.Lock()
	defer k.storage.importsMu.Unlock()
	var bytes int64
	for id, upload := range k.storage.imports {
		if !upload.updatedAt.After(cutoff) {
			bytes += upload.size
			if !dry {
				k.removeSnapshotImport(id, upload)
			}
		}
	}
	return bytes
}

func (k *Kernel) pruneSnapshots(ctx context.Context, now time.Time, dry bool, result *pb.RunGCResponse) error {
	k.storage.snapshotMu.Lock()
	defer k.storage.snapshotMu.Unlock()
	const limit = 256
	recs, err := k.store.ListExpiredWorkspaceSnapshots(ctx, now, limit)
	if err != nil {
		return err
	}
	if len(recs) == limit {
		result.Warnings = append(result.Warnings, "snapshot GC reached the batch limit")
	}
	for _, rec := range recs {
		if err := ctx.Err(); err != nil {
			return err
		}
		if rec.StorageDriver != presignedStorageDriver {
			store, err := k.artifactStore(rec.StorageDriver)
			if err == nil && !dry {
				err = store.Delete(ctx, snapshotArtifactRef(rec))
			}
			if err != nil {
				result.Warnings = append(result.Warnings, "could not delete expired snapshot blob")
				continue
			}
			result.FreedBytes += rec.SizeBytes
		}
		if !dry {
			// Keep the row if deletion fails so a later pass can retry.
			k.updateArtifactStatus(ctx, rec.SnapshotID, artifactCleaned)
			if err := k.store.DeleteWorkspaceSnapshot(ctx, rec.SnapshotID); err != nil {
				return err
			}
		}
	}
	return nil
}

func (k *Kernel) pruneTrackedWorktrees(ctx context.Context, active map[string]struct{}, cutoff time.Time, dry bool, result *pb.RunGCResponse) (map[string]struct{}, error) {
	const limit = 1000
	protected := make(map[string]struct{})
	for _, status := range []pb.ManagedArtifactStatus{artifactRetained, artifactOrphan, artifactActive} {
		recs, err := k.store.ListManagedArtifacts(ctx, spi.ManagedArtifactFilter{
			Kind: artifactWorktree, Status: status, Limit: limit,
		})
		if err != nil {
			return nil, err
		}
		if len(recs) == limit {
			// Omit provider fallback for this pass so it cannot bypass tracking.
			result.Warnings = append(result.Warnings, "worktree GC reached the batch limit")
			protected = nil
		}
		for _, rec := range recs {
			path := k.inventoryDiskPath(rec)
			if path == "" {
				continue
			}
			key := artifactPathKey(path)
			if protected != nil {
				protected[key] = struct{}{}
			}
			if rec.Managed && !rec.UpdatedAt.After(cutoff) && !overlapsAnyPath(key, active) {
				k.pruneTrackedWorktree(ctx, rec, path, dry, result)
			}
		}
	}
	return protected, ctx.Err()
}

func (k *Kernel) pruneTrackedWorktree(ctx context.Context, rec spi.ManagedArtifactRecord, path string, dry bool, result *pb.RunGCResponse) {
	lock := k.runLock(rec.RunID)
	lock.Lock()
	defer lock.Unlock()
	latest, err := k.store.GetManagedArtifact(ctx, rec.ArtifactID)
	if err != nil || latest.Status != rec.Status || !latest.UpdatedAt.Equal(rec.UpdatedAt) || k.activeRun(rec.RunID) != nil {
		return
	}
	exists, bytes, err := diskArtifactSize(ctx, path)
	if err != nil {
		result.Warnings = append(result.Warnings, "could not measure a managed worktree")
		return
	}
	if !exists {
		if !dry {
			k.updateArtifactStatus(ctx, rec.ArtifactID, artifactCleaned)
		}
		return
	}
	provider, err := k.workspaces.Resolve(&pb.WorkspaceSpec{PluginDriver: rec.Driver})
	if rec.Driver == "" || err != nil {
		result.Warnings = append(result.Warnings, "managed worktree provider is unavailable")
		return
	}
	cleaner, ok := provider.(spi.WorkspaceRunCleaner)
	if !ok {
		result.Warnings = append(result.Warnings, "managed worktree provider does not support pruning")
		return
	}
	if !dry {
		cleaned, err := cleaner.CleanupRunWorkspace(ctx, rec.SessionID,
			spi.PreparedWorkspace{Driver: rec.Driver, Path: path, ManagedWT: true}, spi.WorkspaceCleanupOptions{Force: true})
		if err != nil {
			result.Warnings = append(result.Warnings, "managed worktree pruning incomplete")
		}
		if !cleaned.Cleaned {
			return
		}
		k.updateArtifactStatus(ctx, rec.ArtifactID, artifactCleaned)
	}
	result.PrunedWorktrees++
	result.FreedBytes += bytes
}

func (k *Kernel) pruneProviderWorktrees(ctx context.Context, protected map[string]struct{}, age time.Duration, dry bool, result *pb.RunGCResponse) error {
	if protected == nil {
		return nil
	}
	for _, name := range k.workspaces.Names() {
		provider, err := k.workspaces.Resolve(&pb.WorkspaceSpec{PluginDriver: name})
		if err != nil {
			return err
		}
		if pruner, ok := provider.(spi.WorkspacePruner); ok {
			n, bytes, warnings, err := pruner.PruneOrphans(ctx, protected, age, dry)
			result.PrunedWorktrees += n
			result.FreedBytes += bytes
			result.Warnings = append(result.Warnings, warnings...)
			if err != nil && !errors.Is(err, context.Canceled) {
				result.Warnings = append(result.Warnings, "workspace pruning failed for "+name)
			}
		}
	}
	return ctx.Err()
}
