package core

import (
	"math"
	"slices"
	"sync"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

type StorageConfig struct {
	Stores                *spi.ArtifactStoreRegistry
	ScratchDir            string
	SessionStoreDir       string
	ArtifactsDir          string
	WorktreesDir          string
	AllowedArtifactHosts  []string
	MaxSnapshotBytes      int64
	AllowedWorkspaceRoots []string
}

type kernelStorage struct {
	StorageConfig
	scratchMu  sync.Mutex
	inUse      map[string]struct{}
	snapshotMu sync.Mutex
	importsMu  sync.Mutex
	imports    map[string]*snapshotImport
	skillMu    sync.Mutex
	skillLocks map[string]*skillCacheLock
}

// WithStorage configures storage before the kernel begins accepting requests.
func (k *Kernel) WithStorage(cfg StorageConfig) *Kernel {
	cfg.AllowedArtifactHosts = slices.Clone(cfg.AllowedArtifactHosts)
	cfg.AllowedWorkspaceRoots = slices.Clone(cfg.AllowedWorkspaceRoots)
	k.storage.StorageConfig = cfg
	return k
}

func (k *Kernel) scratchDir() string { return k.storage.ScratchDir }

func (k *Kernel) sessionStoreDir() string { return k.storage.SessionStoreDir }

func (k *Kernel) storagePolicy() *pb.PolicyGuardrails {
	_, bundle := k.hybridSnapshot()
	return bundle.GetPolicy()
}

func (k *Kernel) effectiveMaxSnapshotBytes(guard *pb.PolicyGuardrails, target *pb.ArtifactTransferTarget) int64 {
	limit := k.storage.MaxSnapshotBytes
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

func (k *Kernel) artifactStore(driver string) (spi.ArtifactStore, error) {
	if k.storage.Stores == nil {
		return nil, unsupportedSessionOption("artifact storage is unavailable")
	}
	store, err := k.storage.Stores.Resolve(driver)
	if err != nil {
		return nil, unsupportedSessionOption("artifact storage driver is unavailable")
	}
	return store, nil
}
