package core

import (
	"math"
	"slices"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

type StorageConfig struct {
	Stores                *spi.ArtifactStoreRegistry
	ScratchDir            string
	SessionStoreDir       string
	SandboxSessionsDir    string
	ArtifactsDir          string
	WorktreesDir          string
	AllowedArtifactHosts  []string
	MaxSnapshotBytes      int64
	AllowedWorkspaceRoots []string
}

type kernelStorage struct {
	scratch            scratchSpace
	snapshots          snapshotManager
	skills             skillSyncer
	sessionStoreDir    string
	sandboxSessionsDir string
	artifactsDir       string
	worktreesDir       string
}

// WithStorage configures storage before the kernel begins accepting requests.
func (k *Kernel) WithStorage(cfg StorageConfig) *Kernel {
	hosts := slices.Clone(cfg.AllowedArtifactHosts)
	k.storage.scratch.dir = cfg.ScratchDir
	k.storage.sessionStoreDir = cfg.SessionStoreDir
	k.storage.sandboxSessionsDir = cfg.SandboxSessionsDir
	k.storage.artifactsDir = cfg.ArtifactsDir
	k.storage.worktreesDir = cfg.WorktreesDir
	k.storage.skills.scratchDir = cfg.ScratchDir
	k.storage.skills.artifactsDir = cfg.ArtifactsDir
	k.storage.skills.allowedHosts = hosts
	k.storage.snapshots.stores = cfg.Stores
	k.storage.snapshots.artifactsDir = cfg.ArtifactsDir
	k.storage.snapshots.worktreesDir = cfg.WorktreesDir
	k.storage.snapshots.allowedHosts = hosts
	k.storage.snapshots.maxBytes = cfg.MaxSnapshotBytes
	k.storage.snapshots.allowedWorkspaceRoots = slices.Clone(cfg.AllowedWorkspaceRoots)
	return k
}

func (k *Kernel) scratchDir() string { return k.storage.scratch.dir }

func (k *Kernel) sessionStoreDir() string { return k.storage.sessionStoreDir }

func (k *Kernel) sandboxSessionsDir() string { return k.storage.sandboxSessionsDir }

func (k *Kernel) storagePolicy() *pb.PolicyGuardrails {
	_, bundle := k.hybridSnapshot()
	return bundle.GetPolicy()
}

func (s *snapshotManager) effectiveMaxSnapshotBytes(guard *pb.PolicyGuardrails, target *pb.ArtifactTransferTarget) int64 {
	limit := s.maxBytes
	if limit <= 0 {
		limit = 128 << 20
	}
	for _, bound := range []int64{guard.GetMaxSnapshotBytes(), target.GetMaxBytes(), math.MaxInt64 - 1} {
		if bound > 0 {
			limit = min(limit, bound)
		}
	}
	return limit
}

func (s *snapshotManager) artifactStore(driver string) (spi.ArtifactStore, error) {
	if s.stores == nil {
		return nil, unsupportedSessionOption("artifact storage is unavailable")
	}
	store, err := s.stores.Resolve(driver)
	if err != nil {
		return nil, unsupportedSessionOption("artifact storage driver is unavailable")
	}
	return store, nil
}
