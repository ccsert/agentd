package core

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

const (
	artifactSkillCache = pb.ManagedArtifactKind_MANAGED_ARTIFACT_KIND_SKILL_CACHE
	artifactRepoCache  = pb.ManagedArtifactKind_MANAGED_ARTIFACT_KIND_REPO_CACHE
)

func (k *Kernel) walkSkillCaches(ctx context.Context, visit func(*os.Root, os.DirEntry) error) error {
	path := k.storage.skills.skillCacheRoot()
	if path == "" {
		return nil
	}
	if err := privateScratchDir(path); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	root, err := os.OpenRoot(path)
	if err != nil {
		return err
	}
	defer root.Close()
	dir, err := root.Open(".")
	if err != nil {
		return err
	}
	defer dir.Close()
	for {
		items, readErr := dir.ReadDir(128)
		for _, item := range items {
			if err := ctx.Err(); err != nil {
				return err
			}
			name := item.Name()
			if item.IsDir() && (validSnapshotSHA(name) && strings.ToLower(name) == name || strings.HasPrefix(name, ".incoming-")) {
				if err := visit(root, item); err != nil {
					return err
				}
			}
		}
		if errors.Is(readErr, io.EOF) {
			return nil
		}
		if readErr != nil {
			return readErr
		}
	}
}

func (k *Kernel) activeSkillCaches() map[string]struct{} {
	paths := make(map[string]struct{})
	k.mu.RLock()
	defer k.mu.RUnlock()
	for ar := range k.pumps {
		for _, path := range ar.skillCachePaths {
			paths[filepath.Base(path)] = struct{}{}
		}
	}
	return paths
}

func (k *Kernel) pruneSkillCaches(ctx context.Context, cutoff time.Time, dry bool, result *pb.RunGCResponse) error {
	protected := k.activeSkillCaches()
	// Admission has excluded run startup. Keep the bundle stable through GC
	// so a concurrent policy update cannot begin referencing a removed cache.
	k.hybrid.mu.RLock()
	defer k.hybrid.mu.RUnlock()
	for _, skill := range k.hybrid.bundle.GetSkills() {
		digest := strings.ToLower(skill.GetBundleTransfer().GetExpectedSha256())
		if validSnapshotSHA(digest) {
			protected[digest] = struct{}{}
		}
	}
	err := k.walkSkillCaches(ctx, func(root *os.Root, item os.DirEntry) error {
		name := item.Name()
		if _, ok := protected[name]; ok {
			return nil
		}
		info, err := item.Info()
		if err != nil {
			result.Warnings = append(result.Warnings, "could not inspect a skill cache")
			return nil
		}
		if !info.ModTime().Before(cutoff) {
			return nil
		}
		exists, size, err := diskArtifactSize(ctx, filepath.Join(root.Name(), name))
		if err != nil {
			result.Warnings = append(result.Warnings, "could not measure a skill cache")
			return nil
		}
		if !exists {
			return nil
		}
		if !dry {
			if err := root.RemoveAll(name); err != nil {
				result.Warnings = append(result.Warnings, "could not remove a skill cache")
				return nil
			}
		}
		result.PrunedSkillCaches++
		result.FreedBytes += size
		return nil
	})
	if err != nil && ctx.Err() == nil {
		result.Warnings = append(result.Warnings, "skill cache pruning incomplete")
	}
	return ctx.Err()
}

func (k *Kernel) pruneRepoCaches(ctx context.Context, age time.Duration, dry bool, result *pb.RunGCResponse) error {
	for _, name := range k.workspaces.Names() {
		if err := ctx.Err(); err != nil {
			return err
		}
		provider, err := k.workspaces.Resolve(&pb.WorkspaceSpec{PluginDriver: name})
		if err != nil {
			continue
		}
		if pruner, ok := provider.(spi.WorkspaceRepoCachePruner); ok {
			count, size, warnings, err := pruner.PruneRepoCaches(ctx, age, dry)
			result.PrunedRepoCaches += count
			result.FreedBytes += size
			result.Warnings = append(result.Warnings, warnings...)
			if err != nil && ctx.Err() == nil {
				result.Warnings = append(result.Warnings, "repository cache pruning failed for "+name)
			}
		}
	}
	return ctx.Err()
}

func (k *Kernel) appendCacheInventory(ctx context.Context, filter spi.ManagedArtifactFilter, tracked map[string]struct{}, res *pb.ListManagedArtifactsResponse) error {
	if cacheInventoryRoom(filter, res, artifactSkillCache) {
		k.appendSkillCacheInventory(ctx, filter, tracked, res)
	}
	if k.workspaces != nil && cacheInventoryRoom(filter, res, artifactRepoCache) {
		k.appendRepoCacheInventory(ctx, filter, tracked, res)
	}
	return ctx.Err()
}

func cacheInventoryRoom(filter spi.ManagedArtifactFilter, res *pb.ListManagedArtifactsResponse, kind pb.ManagedArtifactKind) bool {
	return (filter.Kind == 0 || filter.Kind == kind) && int64(len(res.Artifacts)) < filter.Limit
}

var errCacheInventoryFull = errors.New("cache inventory reached its limit")

func (k *Kernel) appendSkillCacheInventory(ctx context.Context, filter spi.ManagedArtifactFilter, tracked map[string]struct{}, res *pb.ListManagedArtifactsResponse) {
	active := k.activeSkillCaches()
	err := k.walkSkillCaches(ctx, func(root *os.Root, item os.DirEntry) error {
		if !cacheInventoryRoom(filter, res, artifactSkillCache) {
			return errCacheInventoryFull
		}
		name := item.Name()
		if !validSnapshotSHA(name) || !completeSkillCache(root, name) {
			return nil
		}
		info, err := item.Info()
		if err != nil {
			return nil
		}
		path := filepath.Join(root.Name(), name)
		status := artifactRetained
		if _, ok := active[name]; ok {
			status = artifactActive
		}
		if _, exists := tracked[artifactPathKey(path)]; exists || filter.Status != 0 && filter.Status != status {
			return nil
		}
		exists, size, err := diskArtifactSize(ctx, path)
		if err != nil {
			res.Warnings = append(res.Warnings, "could not measure a skill cache")
			return nil
		}
		if exists {
			appendArtifact(res, spi.ManagedArtifactRecord{
				ArtifactID: pathArtifactID(artifactSkillCache, path), Kind: artifactSkillCache, Status: status,
				Path: path, ExistsOnDisk: true, Managed: true, SizeBytes: size, SHA256: name, UpdatedAt: info.ModTime(),
			})
		}
		return nil
	})
	if err != nil && !errors.Is(err, errCacheInventoryFull) && ctx.Err() == nil {
		res.Warnings = append(res.Warnings, "skill cache inventory incomplete")
	}
}

func (k *Kernel) appendRepoCacheInventory(ctx context.Context, filter spi.ManagedArtifactFilter, tracked map[string]struct{}, res *pb.ListManagedArtifactsResponse) {
	for _, name := range k.workspaces.Names() {
		if ctx.Err() != nil || !cacheInventoryRoom(filter, res, artifactRepoCache) {
			return
		}
		provider, _ := k.workspaces.Resolve(&pb.WorkspaceSpec{PluginDriver: name})
		lister, ok := provider.(spi.WorkspaceRepoCacheLister)
		if !ok {
			continue
		}
		recs, err := lister.ListRepoCaches(ctx)
		if err != nil {
			res.Warnings = append(res.Warnings, "repository cache inventory failed for "+name)
			continue
		}
		for _, rec := range recs {
			if !cacheInventoryRoom(filter, res, artifactRepoCache) {
				return
			}
			rec.Kind = artifactRepoCache
			if rec.Status == 0 {
				rec.Status = artifactRetained
			}
			if filter.Status != 0 && rec.Status != filter.Status || rec.Status == artifactCleaned && !filter.IncludeCleaned {
				continue
			}
			if rec.Driver == "" {
				rec.Driver = name
			}
			if rec.Path != "" {
				path := artifactPathKey(rec.Path)
				if _, exists := tracked[path]; exists {
					continue
				}
				tracked[path] = struct{}{}
				if rec.ArtifactID == "" {
					rec.ArtifactID = pathArtifactID(artifactRepoCache, path)
				}
			}
			appendArtifact(res, rec)
		}
	}
}
