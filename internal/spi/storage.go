package spi

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"sync"
	"time"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

type ArtifactMeta struct {
	ContentType string
	SizeBytes   int64
	SHA256      string
	Metadata    map[string]string
}

type ArtifactRef struct {
	Driver    string
	Key       string
	URI       string
	SizeBytes int64
	SHA256    string
	CreatedAt time.Time
}

// ArtifactStore persists snapshot bytes. The caller closes readers returned by Get.
type ArtifactStore interface {
	Name() string
	Put(ctx context.Context, key string, r io.Reader, meta ArtifactMeta) (ArtifactRef, error)
	Get(ctx context.Context, ref ArtifactRef) (io.ReadCloser, ArtifactMeta, error)
	Delete(ctx context.Context, ref ArtifactRef) error
	List(ctx context.Context, prefix string) ([]ArtifactRef, error)
}

type ArtifactStoreRegistry struct {
	mu            sync.RWMutex
	stores        map[string]ArtifactStore
	defaultDriver string
}

func NewArtifactStoreRegistry(defaultDriver string) *ArtifactStoreRegistry {
	return &ArtifactStoreRegistry{
		stores:        make(map[string]ArtifactStore),
		defaultDriver: defaultDriver,
	}
}

func (r *ArtifactStoreRegistry) Register(store ArtifactStore) error {
	if store == nil {
		return errors.New("artifact store is required")
	}
	name := store.Name()
	if name == "" {
		return errors.New("artifact store name is required")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.stores[name]; exists {
		return fmt.Errorf("duplicate artifact store %q", name)
	}
	r.stores[name] = store
	return nil
}

func (r *ArtifactStoreRegistry) MustRegister(store ArtifactStore) {
	if err := r.Register(store); err != nil {
		panic(err)
	}
}

func (r *ArtifactStoreRegistry) Resolve(driver string) (ArtifactStore, error) {
	if driver == "" {
		driver = r.defaultDriver
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	store, ok := r.stores[driver]
	if !ok {
		return nil, fmt.Errorf("no artifact store registered with name %q", driver)
	}
	return store, nil
}

func (r *ArtifactStoreRegistry) Names() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return slices.Sorted(maps.Keys(r.stores))
}

type SnapshotManifest struct {
	WorkspaceDriver string
	BaseSHA         string
	HeadSHA         string
	Branch          string
	ShadowGit       bool
	HasUncommitted  bool
	Metadata        map[string]string
}

type SnapshotRestoreOptions struct {
	Branch     string
	DetachHead bool
}

var (
	ErrManagedArtifactNotFound   = errors.New("managed artifact not found")
	ErrWorkspaceSnapshotNotFound = errors.New("workspace snapshot not found")
)

type ManagedArtifactRecord struct {
	ArtifactID   string
	Kind         agentdv1.ManagedArtifactKind
	Status       agentdv1.ManagedArtifactStatus
	RunID        string
	SessionID    string
	Driver       string
	Path         string
	Managed      bool
	SizeBytes    int64
	SHA256       string
	ExistsOnDisk bool
	CreatedAt    time.Time
	UpdatedAt    time.Time
	CleanedAt    *time.Time
	Metadata     map[string]string
}

type ManagedArtifactFilter struct {
	Kind           agentdv1.ManagedArtifactKind
	Status         agentdv1.ManagedArtifactStatus
	RunID          string
	IncludeCleaned bool
	Limit          int64
}

type WorkspaceSnapshotRecord struct {
	SnapshotID      string
	RunID           string
	SessionID       string
	WorkspaceDriver string
	StorageDriver   string
	ArtifactKey     string
	ArtifactURI     string
	SHA256          string
	SizeBytes       int64
	BaseSHA         string
	HeadSHA         string
	Branch          string
	ShadowGit       bool
	HasUncommitted  bool
	CreatedAt       time.Time
	ExpiresAt       *time.Time
	Metadata        map[string]string
}

// ArtifactInventoryStore persists inventory and snapshot references independently of run retention.
type ArtifactInventoryStore interface {
	UpsertManagedArtifact(ctx context.Context, record ManagedArtifactRecord) error
	GetManagedArtifact(ctx context.Context, artifactID string) (ManagedArtifactRecord, error)
	ListManagedArtifacts(ctx context.Context, filter ManagedArtifactFilter) ([]ManagedArtifactRecord, error)
	UpdateManagedArtifactStatus(ctx context.Context, artifactID string, status agentdv1.ManagedArtifactStatus, updatedAt time.Time) error

	UpsertWorkspaceSnapshot(ctx context.Context, record WorkspaceSnapshotRecord) error
	GetWorkspaceSnapshot(ctx context.Context, snapshotID string) (WorkspaceSnapshotRecord, error)
	ListWorkspaceSnapshots(ctx context.Context, runID string, limit int64) ([]WorkspaceSnapshotRecord, error)
	ListExpiredWorkspaceSnapshots(ctx context.Context, cutoff time.Time, limit int64) ([]WorkspaceSnapshotRecord, error)
	DeleteWorkspaceSnapshot(ctx context.Context, snapshotID string) error
}
