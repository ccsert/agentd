package core

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func (k *Kernel) pruneStorage(ctx context.Context, req *pb.RunGCRequest, age time.Duration, result *pb.RunGCResponse) error {
	now := time.Now()
	cutoff := now.Add(-age)
	dry := req.GetDryRun()
	if err := k.storage.snapshots.pruneSnapshots(ctx, now, cutoff, dry, result); err != nil {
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
	result.FreedBytes += k.storage.snapshots.pruneSnapshotImports(now.Add(-max(age, 30*time.Minute)), dry)
	k.admission.Lock()
	busy = busy || len(k.preparing) > 0
	k.admission.Unlock()
	_, freed, err := k.sweepScratch(ctx, cutoff, dry, busy, active)
	result.FreedBytes += freed
	if err != nil {
		result.Warnings = append(result.Warnings, "scratch pruning incomplete")
	}
	if err := k.pruneSkillCaches(ctx, cutoff, dry, result); err != nil {
		return err
	}
	if !req.GetPruneWorktrees() || k.workspaces == nil {
		return ctx.Err()
	}
	protected, err := k.pruneTrackedWorktrees(ctx, active, cutoff, dry, result)
	if err != nil {
		return err
	}
	if protected != nil {
		for path := range active {
			protected[path] = struct{}{}
		}
		if err := k.pruneProviderWorktrees(ctx, protected, age, dry, result); err != nil {
			return err
		}
	}
	return k.pruneRepoCaches(ctx, age, dry, result)
}

func (k *Kernel) pruneTrackedWorktrees(ctx context.Context, active map[string]struct{}, cutoff time.Time, dry bool, result *pb.RunGCResponse) (map[string]struct{}, error) {
	const limit = 1000
	protected := make(map[string]struct{})
	guard := k.storagePolicy()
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
			path := inventoryDiskPath(rec, k.storage.artifactsDir)
			if path == "" {
				continue
			}
			key := artifactPathKey(path)
			if protected != nil {
				protected[key] = struct{}{}
			}
			if rec.Managed && !rec.UpdatedAt.After(cutoff) && !overlapsAnyPath(key, active) {
				if err := k.pruneTrackedWorktree(ctx, rec, path, guard, dry, result); err != nil {
					return nil, err
				}
			}
		}
	}
	return protected, ctx.Err()
}

func (k *Kernel) pruneTrackedWorktree(ctx context.Context, rec spi.ManagedArtifactRecord, path string, guard *pb.PolicyGuardrails, dry bool, result *pb.RunGCResponse) error {
	lock := k.runLock(rec.RunID)
	lock.Lock()
	defer lock.Unlock()
	latest, err := k.store.GetManagedArtifact(ctx, rec.ArtifactID)
	// Reuse can replace a path's owner within the same timestamp tick.
	run := spi.RunRecord{RunID: rec.RunID, SessionID: rec.SessionID, Workdir: rec.Path}
	if err != nil || !ownsWorktree(latest, run, rec.Driver) || latest.Status != rec.Status ||
		!latest.UpdatedAt.Equal(rec.UpdatedAt) || k.activeRun(rec.RunID) != nil {
		return nil
	}
	exists, bytes, err := diskArtifactSize(ctx, path)
	if err != nil {
		result.Warnings = append(result.Warnings, "could not measure a managed worktree")
		return nil
	}
	if !exists {
		if !dry {
			updateArtifactStatus(ctx, k.store, rec.ArtifactID, artifactCleaned)
		}
		return nil
	}
	protection, err := k.worktreeSnapshotProtection(ctx, latest, guard, dry)
	if err != nil {
		return err
	}
	provider, err := k.workspaces.Resolve(&pb.WorkspaceSpec{PluginDriver: rec.Driver})
	if rec.Driver == "" || err != nil {
		result.Warnings = append(result.Warnings, "managed worktree provider is unavailable")
		return nil
	}
	cleaner, ok := provider.(spi.WorkspaceRunCleaner)
	if !ok {
		result.Warnings = append(result.Warnings, "managed worktree provider does not support pruning")
		return nil
	}
	lease, err := k.lockManagedWorkspace(ctx, provider, run)
	if err != nil {
		if !errors.Is(err, spi.ErrWorkspaceBusy) {
			result.Warnings = append(result.Warnings, "could not confirm managed worktree for pruning")
		}
		return nil
	}
	defer lease.release()
	if !dry {
		if protection.enabled {
			if err := k.ensureWorktreeSnapshot(ctx, provider, latest, path, protection, guard); err != nil {
				result.Warnings = append(result.Warnings, "snapshot before GC failed; retained worktree "+rec.ArtifactID)
				return nil
			}
		}
		cleaned, err := cleaner.CleanupRunWorkspace(ctx, rec.SessionID,
			spi.PreparedWorkspace{Driver: rec.Driver, Path: path, ManagedWT: true}, spi.WorkspaceCleanupOptions{Force: true})
		if err != nil {
			result.Warnings = append(result.Warnings, "managed worktree pruning incomplete")
		}
		if !cleaned.Cleaned {
			return nil
		}
		updateArtifactStatus(ctx, k.store, rec.ArtifactID, artifactCleaned)
	}
	result.PrunedWorktrees++
	result.FreedBytes += bytes
	return nil
}

func (k *Kernel) worktreeSnapshotProtection(ctx context.Context, rec spi.ManagedArtifactRecord, guard *pb.PolicyGuardrails, dry bool) (snapshotCleanupConfig, error) {
	protection := snapshotCleanupConfig{enabled: rec.Metadata[snapshotBeforeCleanupKey] == "true", driver: rec.Metadata[snapshotStorageDriverKey]}
	if protection.enabled || rec.RunID == "" {
		return protection, nil
	}
	meta, _, err := k.store.GetRunHybridMeta(ctx, rec.RunID)
	if err != nil {
		return protection, fmt.Errorf("read worktree snapshot policy: %w", err)
	}
	protection.enabled = guard.GetDefaultSnapshotBeforeCleanup() || meta.Metadata[snapshotBeforeCleanupKey] == "true"
	if protection.enabled && !dry {
		// Keep the protection across retries even after GC expires run history.
		if rec.Metadata == nil {
			rec.Metadata = make(map[string]string)
		}
		maps.Copy(rec.Metadata, protection.metadata())
		if err := k.store.UpsertManagedArtifact(ctx, rec); err != nil {
			return protection, fmt.Errorf("persist worktree snapshot policy: %w", err)
		}
	}
	return protection, nil
}

func (k *Kernel) ensureWorktreeSnapshot(ctx context.Context, provider spi.WorkspaceProvider, rec spi.ManagedArtifactRecord, path string, protection snapshotCleanupConfig, guard *pb.PolicyGuardrails) error {
	if rec.RunID != "" {
		snapshots, err := k.store.ListWorkspaceSnapshots(ctx, rec.RunID, snapshotScanLimit)
		if err != nil {
			return err
		}
		now := time.Now()
		for _, snapshot := range snapshots {
			if snapshot.ExpiresAt == nil || snapshot.ExpiresAt.After(now) {
				return nil
			}
		}
	}
	run := spi.RunRecord{RunID: rec.RunID, SessionID: rec.SessionID, Workdir: path}
	_, err := k.storage.snapshots.createSnapshot(ctx, provider, run, &pb.CreateWorkspaceSnapshotRequest{StorageDriver: protection.driver}, guard, k.workspaceRedactor(rec.RunID))
	return err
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
