package core

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	artifactWorktree = pb.ManagedArtifactKind_MANAGED_ARTIFACT_KIND_WORKTREE
	artifactSkill    = pb.ManagedArtifactKind_MANAGED_ARTIFACT_KIND_SKILL_PROJECTION
	artifactSnapshot = pb.ManagedArtifactKind_MANAGED_ARTIFACT_KIND_SNAPSHOT
	artifactActive   = pb.ManagedArtifactStatus_MANAGED_ARTIFACT_STATUS_ACTIVE
	artifactRetained = pb.ManagedArtifactStatus_MANAGED_ARTIFACT_STATUS_RETAINED
	artifactCleaned  = pb.ManagedArtifactStatus_MANAGED_ARTIFACT_STATUS_CLEANED
	artifactOrphan   = pb.ManagedArtifactStatus_MANAGED_ARTIFACT_STATUS_ORPHAN
)

func artifactLimit(limit int32) int64 {
	if limit <= 0 {
		return 200
	}
	return int64(min(limit, 1000))
}

func artifactPathKey(path string) string {
	abs, err := filepath.Abs(path)
	if err != nil {
		return filepath.Clean(path)
	}
	if resolved, err := resolveRestorePath(abs); err == nil {
		return resolved
	}
	return abs
}

func pathArtifactID(kind pb.ManagedArtifactKind, path string) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(kind.String()+"\x00"+artifactPathKey(path))))
}

func pathWithin(root, path string) bool {
	rel, err := filepath.Rel(root, path)
	return err == nil && filepath.IsLocal(rel)
}

func overlapsAnyPath(path string, active map[string]struct{}) bool {
	for other := range active {
		if pathWithin(other, path) || pathWithin(path, other) {
			return true
		}
	}
	return false
}

func (k *Kernel) trackWorktree(ctx context.Context, runID, sessionID string, prepared spi.PreparedWorkspace, status pb.ManagedArtifactStatus, snapshot snapshotCleanupConfig) error {
	if !prepared.ManagedWT || prepared.Path == "" {
		return nil
	}
	metadata := snapshot.metadata()
	if prepared.RepositoryBinding != "" {
		if metadata == nil {
			metadata = make(map[string]string)
		}
		metadata[repositoryBindingKey] = prepared.RepositoryBinding
	}
	return k.store.UpsertManagedArtifact(ctx, spi.ManagedArtifactRecord{
		ArtifactID: pathArtifactID(artifactWorktree, prepared.Path), Kind: artifactWorktree, Status: status,
		RunID: runID, SessionID: sessionID, Driver: prepared.Driver, Path: prepared.Path, Managed: true,
		ExistsOnDisk: true, Metadata: metadata,
	})
}

func (k *Kernel) updateWorktreeStatus(ctx context.Context, runID string, path string, status pb.ManagedArtifactStatus) {
	id := pathArtifactID(artifactWorktree, path)
	rec, err := k.store.GetManagedArtifact(ctx, id)
	if err == nil && rec.RunID == runID && rec.Status != artifactCleaned {
		updateArtifactStatus(ctx, k.store, id, status)
	} else if err != nil && !errors.Is(err, spi.ErrManagedArtifactNotFound) {
		slog.Warn("could not read managed worktree inventory")
	}
}

func (k *Kernel) trackSkills(ctx context.Context, spec *pb.RunSpec, skills *spi.MaterializedSkills) error {
	if skills == nil {
		return nil
	}
	return k.store.UpsertManagedArtifact(ctx, spi.ManagedArtifactRecord{
		ArtifactID: pathArtifactID(artifactSkill, skills.RootDir), Kind: artifactSkill, Status: artifactActive,
		RunID: spec.GetRunId(), SessionID: spec.GetSessionId(), Driver: spec.GetRuntimeId(),
		Path: skills.RootDir, Managed: true, ExistsOnDisk: true,
	})
}

func (k *Kernel) cleanupSkills(ctx context.Context, skills *spi.MaterializedSkills) {
	if skills == nil {
		return
	}
	if err := skills.Cleanup(); err != nil {
		slog.Warn("skill projection cleanup failed")
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	updateArtifactStatus(ctx, k.store, pathArtifactID(artifactSkill, skills.RootDir), artifactCleaned)
}

func updateArtifactStatus(ctx context.Context, store spi.ArtifactInventoryStore, id string, status pb.ManagedArtifactStatus) {
	if err := store.UpdateManagedArtifactStatus(ctx, id, status, time.Now()); err != nil && !errors.Is(err, spi.ErrManagedArtifactNotFound) {
		slog.Warn("could not update managed artifact inventory")
	}
}

func diskArtifactSize(ctx context.Context, path string) (bool, int64, error) {
	var size int64
	_, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, 0, nil
	}
	if err != nil {
		return false, 0, err
	}
	err = filepath.WalkDir(path, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if d.Type().IsRegular() {
			info, err := d.Info()
			if err != nil {
				return err
			}
			size += info.Size()
		}
		return nil
	})
	return true, size, err
}

func inventoryDiskPath(rec spi.ManagedArtifactRecord, artifactsDir string) string {
	if rec.Path == "" {
		return ""
	}
	if filepath.IsAbs(rec.Path) || !strings.Contains(rec.Path, "://") {
		return rec.Path
	}
	if rec.Kind == artifactSnapshot && artifactsDir != "" {
		key := snapshotKey(rec.ArtifactID)
		if rec.Path == rec.Driver+"://"+key {
			return filepath.Join(artifactsDir, filepath.FromSlash(key))
		}
	}
	return ""
}

func (k *Kernel) activeArtifactPaths(ctx context.Context) (map[string]struct{}, bool, bool, error) {
	const limit = 10000
	dirs, err := k.store.ListActiveWorkdirs(ctx, limit)
	if err != nil {
		return nil, false, false, err
	}
	paths := make(map[string]struct{}, len(dirs))
	k.warm.mu.Lock()
	defer k.warm.mu.Unlock()
	for _, entry := range k.warm.entries {
		if entry.skills != nil {
			paths[artifactPathKey(entry.skills.RootDir)] = struct{}{}
		}
	}
	for _, path := range dirs {
		if path != "" {
			paths[artifactPathKey(path)] = struct{}{}
		}
	}
	k.mu.RLock()
	defer k.mu.RUnlock()
	for ar := range k.pumps {
		if ar.record.Workdir != "" {
			paths[artifactPathKey(ar.record.Workdir)] = struct{}{}
		}
		if ar.skills != nil {
			paths[artifactPathKey(ar.skills.RootDir)] = struct{}{}
		}
	}
	return paths, len(k.warm.entries) > 0 || len(k.pumps) > 0 || len(k.openingRuns) > 0 || len(dirs) > 0, len(dirs) >= limit, nil
}

func (k *Kernel) ListManagedArtifacts(ctx context.Context, req *pb.ListManagedArtifactsRequest) (*pb.ListManagedArtifactsResponse, error) {
	filter := spi.ManagedArtifactFilter{
		Kind: req.GetKind(), Status: req.GetStatus(), RunID: req.GetRunId(),
		IncludeCleaned: req.GetIncludeCleaned() || req.GetStatus() == artifactCleaned, Limit: artifactLimit(req.GetLimit()),
	}
	recs, err := k.store.ListManagedArtifacts(ctx, filter)
	if err != nil {
		return nil, err
	}
	res := &pb.ListManagedArtifactsResponse{ScratchDir: k.scratchDir(), ArtifactsDir: k.storage.artifactsDir}
	tracked := make(map[string]struct{}, len(recs))
	for _, rec := range recs {
		if path := inventoryDiskPath(rec, k.storage.artifactsDir); path != "" {
			tracked[artifactPathKey(path)] = struct{}{}
			rec.ExistsOnDisk, rec.SizeBytes, err = diskArtifactSize(ctx, path)
			if err != nil {
				res.Warnings = append(res.Warnings, "could not measure "+rec.Path)
			}
		}
		appendArtifact(res, rec)
	}
	if int64(len(recs)) < filter.Limit && filter.RunID == "" && (filter.Status == 0 || filter.Status == artifactOrphan) {
		if filter.Kind != artifactSnapshot {
			err = k.appendOrphanArtifacts(ctx, filter, tracked, res)
		}
		if err == nil && int64(len(res.Artifacts)) < filter.Limit && (filter.Kind == 0 || filter.Kind == artifactSnapshot) {
			err = k.storage.snapshots.appendOrphanSnapshots(ctx, filter.Limit, res)
		}
	}
	if err == nil && filter.RunID == "" {
		err = k.appendCacheInventory(ctx, filter, tracked, res)
	}
	if err == nil {
		err = ctx.Err()
	}
	return res, err
}

func (k *Kernel) appendOrphanArtifacts(ctx context.Context, filter spi.ManagedArtifactFilter, tracked map[string]struct{}, res *pb.ListManagedArtifactsResponse) error {
	active, busy, truncated, err := k.activeArtifactPaths(ctx)
	if err != nil {
		return err
	}
	if truncated {
		res.Warnings = append(res.Warnings, "active workspace list reached its limit")
		return nil
	}
	if k.scratchDir() == "" && k.storage.worktreesDir == "" {
		return nil
	}
	// Include rows hidden by the response filters. Path IDs also let the disk
	// scan recognize kernel-tracked entries past this bounded query.
	known, err := k.store.ListManagedArtifacts(ctx, spi.ManagedArtifactFilter{
		Kind: filter.Kind, IncludeCleaned: true, Limit: 1000,
	})
	if err != nil {
		return err
	}
	for _, rec := range known {
		if path := inventoryDiskPath(rec, k.storage.artifactsDir); path != "" {
			tracked[artifactPathKey(path)] = struct{}{}
		}
	}
	k.storage.scratch.mu.Lock()
	defer k.storage.scratch.mu.Unlock()
	for _, group := range scratchKinds {
		if k.scratchDir() == "" || busy && group.name == "runtime-cfg" {
			continue
		}
		if err := k.scanOrphanArtifacts(ctx, filepath.Join(k.scratchDir(), group.name), group.kind, filter, active, tracked, res); err != nil {
			return err
		}
	}
	return k.scanOrphanArtifacts(ctx, k.storage.worktreesDir, artifactWorktree, filter, active, tracked, res)
}

func (k *Kernel) scanOrphanArtifacts(ctx context.Context, root string, kind pb.ManagedArtifactKind, filter spi.ManagedArtifactFilter, active, tracked map[string]struct{}, res *pb.ListManagedArtifactsResponse) error {
	if root == "" || filter.Kind != 0 && filter.Kind != kind || int64(len(res.Artifacts)) >= filter.Limit {
		return nil
	}
	info, err := os.Lstat(root)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil || !info.IsDir() {
		res.Warnings = append(res.Warnings, "could not inspect "+root)
		return nil
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		res.Warnings = append(res.Warnings, "could not scan "+root)
		return nil
	}
	for _, entry := range entries {
		if int64(len(res.Artifacts)) >= filter.Limit {
			break
		}
		if !entry.IsDir() && (kind != pb.ManagedArtifactKind_MANAGED_ARTIFACT_KIND_STAGING || !entry.Type().IsRegular()) {
			continue
		}
		path := artifactPathKey(filepath.Join(root, entry.Name()))
		_, known := tracked[path]
		_, inUse := k.storage.scratch.inUse[path]
		if known || inUse || overlapsAnyPath(path, active) {
			continue
		}
		id := pathArtifactID(kind, path)
		if _, err := k.store.GetManagedArtifact(ctx, id); !errors.Is(err, spi.ErrManagedArtifactNotFound) {
			if err != nil {
				return err
			}
			continue
		}
		exists, size, err := diskArtifactSize(ctx, path)
		if err != nil {
			res.Warnings = append(res.Warnings, "could not measure "+path)
		}
		if exists {
			appendArtifact(res, spi.ManagedArtifactRecord{ArtifactID: id, Kind: kind, Status: artifactOrphan,
				Path: path, ExistsOnDisk: true, Managed: true, SizeBytes: size})
		}
	}
	return nil
}

func appendArtifact(res *pb.ListManagedArtifactsResponse, rec spi.ManagedArtifactRecord) {
	msg := &pb.ManagedArtifact{
		ArtifactId: rec.ArtifactID, Kind: rec.Kind, Status: rec.Status, RunId: rec.RunID, SessionId: rec.SessionID,
		Driver: rec.Driver, Path: rec.Path, Managed: rec.Managed, SizeBytes: rec.SizeBytes, Sha256: rec.SHA256,
		ExistsOnDisk: rec.ExistsOnDisk, Metadata: rec.Metadata,
	}
	if !rec.CreatedAt.IsZero() {
		msg.CreatedAt = timestamppb.New(rec.CreatedAt)
	}
	if !rec.UpdatedAt.IsZero() {
		msg.UpdatedAt = timestamppb.New(rec.UpdatedAt)
	}
	if rec.CleanedAt != nil {
		msg.CleanedAt = timestamppb.New(*rec.CleanedAt)
	}
	res.Artifacts = append(res.Artifacts, msg)
	res.TotalSizeBytes += rec.SizeBytes
}
