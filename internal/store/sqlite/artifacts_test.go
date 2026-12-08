package sqlite_test

import (
	"errors"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestManagedArtifactInventory(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "state.db")
	st := openHybridStore(t, path)
	now := time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC)
	const (
		worktree = pb.ManagedArtifactKind_MANAGED_ARTIFACT_KIND_WORKTREE
		staging  = pb.ManagedArtifactKind_MANAGED_ARTIFACT_KIND_STAGING
		active   = pb.ManagedArtifactStatus_MANAGED_ARTIFACT_STATUS_ACTIVE
		retained = pb.ManagedArtifactStatus_MANAGED_ARTIFACT_STATUS_RETAINED
		cleaned  = pb.ManagedArtifactStatus_MANAGED_ARTIFACT_STATUS_CLEANED
	)
	record := spi.ManagedArtifactRecord{
		ArtifactID: "worktree", Kind: worktree, Status: active, RunID: "run", SessionID: "session",
		Driver: "custom-driver", Path: "/work", Managed: true, SizeBytes: 20, SHA256: "digest",
		ExistsOnDisk: true, CreatedAt: now, UpdatedAt: now, Metadata: map[string]string{"source": "run"},
	}
	requireHybridWrite(t, st.UpsertManagedArtifact(ctx, record))
	requireHybridWrite(t, st.UpsertManagedArtifact(ctx, spi.ManagedArtifactRecord{
		ArtifactID: "stage", RunID: "run", Kind: staging, Status: active, Path: "/stage",
		CreatedAt: now, UpdatedAt: now,
	}))
	requireHybridWrite(t, st.UpsertManagedArtifact(ctx, spi.ManagedArtifactRecord{
		ArtifactID: "other", RunID: "other-run", Kind: worktree, Status: retained, Path: "/other",
		CreatedAt: now, UpdatedAt: now,
	}))

	update := record
	update.SizeBytes = 21
	update.CreatedAt, update.UpdatedAt = now.Add(time.Second), now.Add(time.Second)
	requireHybridWrite(t, st.UpsertManagedArtifact(ctx, update))
	update.CreatedAt = now
	got, err := st.GetManagedArtifact(ctx, record.ArtifactID)
	if err != nil || !reflect.DeepEqual(got, update) {
		t.Fatalf("upserted artifact = %+v, %v", got, err)
	}

	assertList := func(filter spi.ManagedArtifactFilter, ids ...string) {
		t.Helper()
		rows, err := st.ListManagedArtifacts(ctx, filter)
		if err != nil || len(rows) != len(ids) {
			t.Fatalf("list %+v = %+v, %v, want %v", filter, rows, err, ids)
		}
		for i, id := range ids {
			if rows[i].ArtifactID != id {
				t.Fatalf("list %+v = %+v, want %v", filter, rows, ids)
			}
		}
	}
	assertList(spi.ManagedArtifactFilter{RunID: "run", Limit: 1}, "worktree")
	assertList(spi.ManagedArtifactFilter{Kind: worktree, Status: retained}, "other")
	assertList(spi.ManagedArtifactFilter{RunID: "run", Kind: staging, Status: active}, "stage")

	cleanedAt := now.Add(2 * time.Second)
	requireHybridWrite(t, st.UpdateManagedArtifactStatus(ctx, "worktree", cleaned, cleanedAt))
	requireHybridWrite(t, st.UpdateManagedArtifactStatus(ctx, "worktree", cleaned, cleanedAt.Add(time.Second)))
	assertList(spi.ManagedArtifactFilter{RunID: "run"}, "stage")
	assertList(spi.ManagedArtifactFilter{RunID: "run", IncludeCleaned: true, Status: cleaned}, "worktree")
	got, err = st.GetManagedArtifact(ctx, "worktree")
	if err != nil || got.CleanedAt == nil || !got.CleanedAt.Equal(cleanedAt) || got.ExistsOnDisk || !got.UpdatedAt.Equal(cleanedAt.Add(time.Second)) {
		t.Fatalf("cleaned artifact = %+v, %v", got, err)
	}
	requireHybridWrite(t, st.UpdateManagedArtifactStatus(ctx, "worktree", active, now.Add(4*time.Second)))
	if err := st.UpdateManagedArtifactStatus(ctx, "missing", cleaned, now); !errors.Is(err, spi.ErrManagedArtifactNotFound) {
		t.Fatalf("status update on missing row: %v", err)
	}
	requireHybridWrite(t, st.Close())
	st = openHybridStore(t, path)
	got, err = st.GetManagedArtifact(ctx, "worktree")
	if err != nil || got.Status != active || got.CleanedAt != nil {
		t.Fatalf("reopened artifact = %+v, %v", got, err)
	}
	if _, err := st.GetManagedArtifact(ctx, "missing"); !errors.Is(err, spi.ErrManagedArtifactNotFound) {
		t.Fatalf("get on missing row: %v", err)
	}
}

func TestWorkspaceSnapshotInventory(t *testing.T) {
	ctx := t.Context()
	st := openHybridStore(t, filepath.Join(t.TempDir(), "state.db"))
	now := time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC)
	later, earlier := now.Add(time.Hour), now.Add(-time.Hour)
	snapshot := spi.WorkspaceSnapshotRecord{
		SnapshotID: "at-cutoff", RunID: "run", SessionID: "session", StorageDriver: "remote",
		WorkspaceDriver: "custom", ArtifactKey: "key", ArtifactURI: "remote://path", SHA256: "digest",
		SizeBytes: 42, BaseSHA: "base", HeadSHA: "head", Branch: "topic", ShadowGit: true,
		HasUncommitted: true, CreatedAt: now.Add(-time.Minute), Metadata: map[string]string{"key": "value"},
	}
	requireHybridWrite(t, st.UpsertWorkspaceSnapshot(ctx, snapshot))
	snapshot.ExpiresAt = &now
	requireHybridWrite(t, st.UpsertWorkspaceSnapshot(ctx, snapshot))
	for _, record := range []spi.WorkspaceSnapshotRecord{
		{SnapshotID: "future", RunID: "run", CreatedAt: now, ExpiresAt: &later},
		{SnapshotID: "never", RunID: "another-run", CreatedAt: now},
		{SnapshotID: "overdue", RunID: "another-run", CreatedAt: earlier, ExpiresAt: &earlier},
	} {
		requireHybridWrite(t, st.UpsertWorkspaceSnapshot(ctx, record))
	}
	got, err := st.GetWorkspaceSnapshot(ctx, snapshot.SnapshotID)
	if err != nil || !reflect.DeepEqual(got, snapshot) {
		t.Fatalf("snapshot = %+v, %v", got, err)
	}
	rows, err := st.ListWorkspaceSnapshots(ctx, "run", 1)
	if err != nil || len(rows) != 1 || rows[0].SnapshotID != "future" {
		t.Fatalf("listed snapshots = %+v, %v", rows, err)
	}
	rows, err = st.ListExpiredWorkspaceSnapshots(ctx, now, 1)
	if err != nil || len(rows) != 1 || rows[0].SnapshotID != "overdue" {
		t.Fatalf("oldest expired snapshots = %+v, %v", rows, err)
	}
	rows, err = st.ListExpiredWorkspaceSnapshots(ctx, now, 10)
	if err != nil || len(rows) != 2 || rows[1].SnapshotID != snapshot.SnapshotID {
		t.Fatalf("expired snapshots = %+v, %v", rows, err)
	}
	requireHybridWrite(t, st.DeleteWorkspaceSnapshot(ctx, snapshot.SnapshotID))
	requireHybridWrite(t, st.DeleteWorkspaceSnapshot(ctx, snapshot.SnapshotID))
	if _, err := st.GetWorkspaceSnapshot(ctx, snapshot.SnapshotID); !errors.Is(err, spi.ErrWorkspaceSnapshotNotFound) {
		t.Fatalf("deleted snapshot error = %v", err)
	}
}
