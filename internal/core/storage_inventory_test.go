package core_test

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestManagedInventoryAndExtendedGC(t *testing.T) {
	k, st, w, cfg := snapshotFixture(t, &hybridDriver{})
	ctx := t.Context()
	past := time.Now().Add(-time.Hour)
	paths := []string{
		filepath.Join(cfg.ScratchDir, "runtime-cfg", "old"),
		filepath.Join(cfg.ScratchDir, "skills", "old"),
		filepath.Join(cfg.ScratchDir, "staging", "old"),
		filepath.Join(cfg.WorktreesDir, "orphan"),
	}
	for _, path := range paths {
		writeSnapshotFixture(t, path, "orphan")
		if err := os.Chtimes(path, past, past); err != nil {
			t.Fatal(err)
		}
	}
	tracked := spi.ManagedArtifactRecord{
		ArtifactID: "tracked-custom-path", Kind: pb.ManagedArtifactKind_MANAGED_ARTIFACT_KIND_WORKTREE,
		Status: pb.ManagedArtifactStatus_MANAGED_ARTIFACT_STATUS_RETAINED, Driver: w.Name(),
		Path: w.path, Managed: true, RunID: sourceRunID, SessionID: "snapshot-session", UpdatedAt: past,
	}
	if err := st.UpsertManagedArtifact(ctx, tracked); err != nil {
		t.Fatal(err)
	}
	snapshot, err := k.CreateWorkspaceSnapshot(ctx, &pb.CreateWorkspaceSnapshotRequest{RunId: sourceRunID})
	if err != nil {
		t.Fatal(err)
	}
	snapshotID := snapshot.GetSnapshot().GetSnapshotId()
	rec, err := st.GetWorkspaceSnapshot(ctx, snapshotID)
	if err != nil {
		t.Fatal(err)
	}
	rec.ExpiresAt = &past
	if err := st.UpsertWorkspaceSnapshot(ctx, rec); err != nil {
		t.Fatal(err)
	}
	inventory, err := k.ListManagedArtifacts(ctx, &pb.ListManagedArtifactsRequest{})
	if err != nil || len(inventory.GetArtifacts()) != 6 || inventory.GetTotalSizeBytes() != 2*int64(len(snapshotPayload))+4*int64(len("orphan")) {
		t.Fatalf("inventory: %v, %v", inventory, err)
	}
	kind, status := pb.ManagedArtifactKind_MANAGED_ARTIFACT_KIND_WORKTREE, pb.ManagedArtifactStatus_MANAGED_ARTIFACT_STATUS_ORPHAN
	filteredPath := filepath.Join(cfg.WorktreesDir, "filtered-retained")
	writeSnapshotFixture(t, filteredPath, "keep")
	filtered := tracked
	filtered.ArtifactID, filtered.Path, filtered.UpdatedAt = "other-tracked-path", filteredPath, time.Now()
	if err := st.UpsertManagedArtifact(ctx, filtered); err != nil {
		t.Fatal(err)
	}
	orphans, err := k.ListManagedArtifacts(ctx, &pb.ListManagedArtifactsRequest{Kind: &kind, Status: &status, Limit: 2})
	canonicalOrphan, _ := filepath.EvalSymlinks(paths[3])
	if err != nil || len(orphans.GetArtifacts()) != 1 || orphans.GetArtifacts()[0].GetPath() != canonicalOrphan {
		t.Fatalf("filtered inventory: %v, %v", orphans, err)
	}

	for _, dry := range []bool{true, false} {
		resp, err := k.RunGC(ctx, &pb.RunGCRequest{OlderThanSeconds: 60, PruneWorktrees: true, DryRun: dry})
		if err != nil || resp.GetPrunedWorktrees() != 1 || resp.GetFreedBytes() != 2*int64(len(snapshotPayload))+3*int64(len("orphan")) {
			t.Fatalf("GC dry=%t: %v, %v", dry, resp, err)
		}
		for _, path := range append(paths[:3:3], w.path, filepath.Join(cfg.ArtifactsDir, "snapshots", snapshotID+".tar.gz")) {
			if _, err := os.Stat(path); dry && err != nil || !dry && !os.IsNotExist(err) {
				t.Fatalf("GC dry=%t, %s: %v", dry, path, err)
			}
		}
	}
	if _, err := st.GetWorkspaceSnapshot(ctx, snapshotID); !errors.Is(err, spi.ErrWorkspaceSnapshotNotFound) {
		t.Fatalf("expired snapshot row leaked: %v", err)
	}
	for _, id := range []string{snapshotID, tracked.ArtifactID} {
		row, err := st.GetManagedArtifact(ctx, id)
		if err != nil || row.CleanedAt == nil || row.Status != pb.ManagedArtifactStatus_MANAGED_ARTIFACT_STATUS_CLEANED {
			t.Fatalf("artifact %s not marked cleaned: %v, %v", id, row, err)
		}
	}
}
