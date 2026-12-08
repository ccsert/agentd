package core_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

type datedSnapshotStore struct {
	spi.ArtifactStore
	oldKeys   []string
	createdAt time.Time
	deleteErr error
}

func (s *datedSnapshotStore) List(ctx context.Context, prefix string) ([]spi.ArtifactRef, error) {
	refs, err := s.ArtifactStore.List(ctx, prefix)
	for i := range refs {
		if slices.Contains(s.oldKeys, refs[i].Key) {
			refs[i].CreatedAt = s.createdAt
		}
	}
	return refs, err
}

func (s *datedSnapshotStore) Delete(ctx context.Context, ref spi.ArtifactRef) error {
	if s.deleteErr != nil {
		return s.deleteErr
	}
	return s.ArtifactStore.Delete(ctx, ref)
}

type unavailableSnapshotStore struct{ spi.ArtifactStore }

func (unavailableSnapshotStore) Name() string { return "unavailable" }

func (unavailableSnapshotStore) List(context.Context, string) ([]spi.ArtifactRef, error) {
	return nil, errors.New("artifact backend unavailable")
}

func TestSnapshotOrphanInventoryAndGC(t *testing.T) {
	ctx := t.Context()
	k, db, _, cfg := snapshotFixture(t, &hybridDriver{})
	const (
		orphanKey  = "snapshots/orphan.tar.gz"
		freshKey   = "snapshots/fresh.tar.gz"
		indexedKey = "snapshots/indexed-by-key.tar.gz"
		indexedURI = "snapshots/indexed-by-uri.tar.gz"
		unrelated  = "other/keep"
		blob       = "snapshot-blob"
	)
	base, err := cfg.Stores.Resolve("")
	if err != nil {
		t.Fatal(err)
	}
	created := time.Now().Add(-2 * time.Hour).UTC()
	store := &datedSnapshotStore{ArtifactStore: base, oldKeys: []string{orphanKey, indexedKey, indexedURI, unrelated}, createdAt: created}
	cfg.Stores = spi.NewArtifactStoreRegistry(store.Name())
	cfg.Stores.MustRegister(store)
	cfg.Stores.MustRegister(unavailableSnapshotStore{})
	k.WithStorage(cfg)
	refs := make(map[string]spi.ArtifactRef)
	for _, key := range []string{orphanKey, freshKey, indexedKey, indexedURI, unrelated} {
		ref, err := store.Put(ctx, key, strings.NewReader(blob), spi.ArtifactMeta{})
		if err != nil {
			t.Fatal(err)
		}
		refs[key] = ref
	}
	// Simulate rows committed before a crash, with no managed-artifact row.
	for _, rec := range []spi.WorkspaceSnapshotRecord{
		{SnapshotID: "by-key", StorageDriver: store.Name(), ArtifactKey: indexedKey, ArtifactURI: "obj://unused"},
		{SnapshotID: "by-uri", StorageDriver: store.Name(), ArtifactURI: refs[indexedURI].URI},
	} {
		if err := db.UpsertWorkspaceSnapshot(ctx, rec); err != nil {
			t.Fatal(err)
		}
	}

	kind, status := pb.ManagedArtifactKind_MANAGED_ARTIFACT_KIND_SNAPSHOT, pb.ManagedArtifactStatus_MANAGED_ARTIFACT_STATUS_ORPHAN
	req := &pb.ListManagedArtifactsRequest{Kind: &kind, Status: &status}
	listed, err := k.ListManagedArtifacts(ctx, req)
	if err != nil || len(listed.GetArtifacts()) != 2 || len(listed.GetWarnings()) != 1 || listed.GetTotalSizeBytes() != 2*int64(len(blob)) {
		t.Fatalf("orphan listing: %v, %v", listed, err)
	}
	for _, item := range listed.GetArtifacts() {
		if item.GetSizeBytes() != int64(len(blob)) || !item.GetExistsOnDisk() || item.GetKind() != kind || item.GetStatus() != status {
			t.Fatalf("orphan metadata: %v", item)
		}
		switch item.GetPath() {
		case refs[orphanKey].URI:
			if !item.GetCreatedAt().AsTime().Equal(created) {
				t.Fatalf("orphan time: %v", item.GetCreatedAt())
			}
		case refs[freshKey].URI:
			if !item.GetCreatedAt().AsTime().Equal(refs[freshKey].CreatedAt) {
				t.Fatalf("fresh blob time: %v", item.GetCreatedAt())
			}
		default:
			t.Fatalf("unexpected orphan: %v", item)
		}
	}

	runGC := func(dry bool, freed int64, warnings int) {
		t.Helper()
		got, err := k.RunGC(ctx, &pb.RunGCRequest{OlderThanSeconds: 3600, DryRun: dry})
		if err != nil || got.GetFreedBytes() != freed || len(got.GetWarnings()) != warnings {
			t.Fatalf("GC (dry=%v): %v, %v", dry, got, err)
		}
	}
	runGC(true, int64(len(blob)), 1)
	orphanPath := filepath.Join(cfg.ArtifactsDir, filepath.FromSlash(orphanKey))
	if _, err := os.Stat(orphanPath); err != nil {
		t.Fatalf("dry-run removed the orphan: %v", err)
	}
	store.deleteErr = errors.New("transient deletion error")
	runGC(false, 0, 2)
	if _, err := os.Stat(orphanPath); err != nil {
		t.Fatalf("orphan missing after failed deletion: %v", err)
	}
	store.deleteErr = nil
	runGC(false, int64(len(blob)), 1)
	if _, err := os.Stat(orphanPath); !os.IsNotExist(err) {
		t.Fatalf("orphan still exists: %v", err)
	}
	for _, key := range []string{freshKey, indexedKey, indexedURI, unrelated} {
		if _, err := os.Stat(filepath.Join(cfg.ArtifactsDir, filepath.FromSlash(key))); err != nil {
			t.Fatalf("unexpected removal of %s: %v", key, err)
		}
	}
	listed, err = k.ListManagedArtifacts(ctx, req)
	if err != nil || len(listed.GetArtifacts()) != 1 || listed.GetArtifacts()[0].GetPath() != refs[freshKey].URI {
		t.Fatalf("orphan readback after GC: %v, %v", listed, err)
	}
}

func TestGCPreservesWorktreeUntilProtectedSnapshotSucceeds(t *testing.T) {
	for _, source := range []string{"artifact", "run", "platform", "existing snapshot"} {
		t.Run(source, func(t *testing.T) {
			ctx := t.Context()
			k, db, workspace, _ := snapshotFixture(t, &hybridDriver{})
			past := time.Now().Add(-time.Hour)
			run, err := db.GetRun(ctx, sourceRunID)
			if err != nil {
				t.Fatal(err)
			}
			run.CompletedAt = &past
			run.UpdatedAt = past
			if err := db.UpsertRun(ctx, run); err != nil {
				t.Fatal(err)
			}
			const marker = "snapshot_before_cleanup"
			artifact := spi.ManagedArtifactRecord{
				ArtifactID: "protected-worktree", Kind: pb.ManagedArtifactKind_MANAGED_ARTIFACT_KIND_WORKTREE,
				Status: pb.ManagedArtifactStatus_MANAGED_ARTIFACT_STATUS_RETAINED, RunID: run.RunID, SessionID: run.SessionID,
				Path: workspace.path, Driver: workspace.Name(), Managed: true, UpdatedAt: past,
			}
			switch source {
			case "artifact", "existing snapshot":
				artifact.Metadata = map[string]string{marker: "true"}
			case "run":
				meta, _, err := db.GetRunHybridMeta(ctx, run.RunID)
				if err != nil {
					t.Fatal(err)
				}
				meta.Metadata = map[string]string{marker: "true"}
				if err := db.UpsertRunHybridMeta(ctx, meta); err != nil {
					t.Fatal(err)
				}
			case "platform":
				if err := k.ApplyCapabilityBundle(ctx, &pb.CapabilityBundle{Policy: &pb.PolicyGuardrails{DefaultSnapshotBeforeCleanup: true}}); err != nil {
					t.Fatal(err)
				}
			}
			if err := db.UpsertManagedArtifact(ctx, artifact); err != nil {
				t.Fatal(err)
			}
			existing := source == "existing snapshot"
			if existing {
				if _, err := k.CreateWorkspaceSnapshot(ctx, &pb.CreateWorkspaceSnapshotRequest{RunId: run.RunID}); err != nil {
					t.Fatal(err)
				}
			}
			workspace.exportErr = errors.New("snapshot backend unavailable")
			req := &pb.RunGCRequest{OlderThanSeconds: 60, PruneWorktrees: true, DryRun: true}
			dry, err := k.RunGC(ctx, req)
			if err != nil || dry.GetPrunedWorktrees() != 1 || len(dry.GetWarnings()) != 0 || len(workspace.calls) != 0 {
				t.Fatalf("dry run attempted a snapshot or cleanup: %v, %v", dry, err)
			}
			req.DryRun = false
			if !existing {
				result, err := k.RunGC(ctx, req)
				if err != nil || result.GetPrunedWorktrees() != 0 || len(result.GetWarnings()) != 1 || len(workspace.calls) != 0 {
					t.Fatalf("worktree was not protected: %v, %v", result, err)
				}
				assertSnapshotContents(t, workspace.path, snapshotPayload)
				reloaded, err := db.GetManagedArtifact(ctx, artifact.ArtifactID)
				if err != nil || reloaded.Metadata[marker] != "true" {
					t.Fatalf("protection lost after failure: %v, %v", reloaded, err)
				}
				if _, err := db.GetRun(ctx, run.RunID); !errors.Is(err, spi.ErrRunNotFound) {
					t.Fatalf("expected run history to expire before retry: %v", err)
				}
				workspace.exportErr = nil
			}
			result, err := k.RunGC(ctx, req)
			if err != nil || result.GetPrunedWorktrees() != 1 || len(result.GetWarnings()) != 0 || len(workspace.calls) != 1 {
				t.Fatalf("GC did not clean the protected tree: %v, %v", result, err)
			}
			if _, err := os.Stat(workspace.path); !os.IsNotExist(err) {
				t.Fatalf("worktree still exists: %v", err)
			}
			snapshots, err := db.ListWorkspaceSnapshots(ctx, run.RunID, 5)
			if err != nil || len(snapshots) != 1 || snapshots[0].SizeBytes != int64(len(snapshotPayload)) {
				t.Fatalf("retained snapshot: %v, %v", snapshots, err)
			}
		})
	}
}
