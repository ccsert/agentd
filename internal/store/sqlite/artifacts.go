package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/store/sqlite/sqlcgen"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

const cleanedArtifactStatus = pb.ManagedArtifactStatus_MANAGED_ARTIFACT_STATUS_CLEANED

func (s *Store) UpsertManagedArtifact(ctx context.Context, rec spi.ManagedArtifactRecord) error {
	if rec.ArtifactID == "" {
		return errors.New("artifact ID is required")
	}
	data, err := json.Marshal(rec.Metadata)
	if err != nil {
		return fmt.Errorf("encode artifact metadata: %w", err)
	}
	if rec.UpdatedAt.IsZero() {
		rec.UpdatedAt = time.Now()
	}
	if rec.CreatedAt.IsZero() {
		rec.CreatedAt = rec.UpdatedAt
	}
	if rec.Status == cleanedArtifactStatus {
		rec.ExistsOnDisk = false
		if rec.CleanedAt == nil {
			rec.CleanedAt = &rec.UpdatedAt
		}
	} else {
		rec.CleanedAt = nil
	}
	return s.writeQueries.UpsertManagedArtifact(ctx, sqlcgen.UpsertManagedArtifactParams{
		ArtifactID: rec.ArtifactID, Kind: int64(rec.Kind), Status: int64(rec.Status), RunID: rec.RunID,
		SessionID: rec.SessionID, Driver: rec.Driver, Path: rec.Path, Managed: rec.Managed,
		SizeBytes: rec.SizeBytes, Sha256: rec.SHA256, ExistsOnDisk: rec.ExistsOnDisk,
		CreatedAtMs: rec.CreatedAt.UnixMilli(), UpdatedAtMs: rec.UpdatedAt.UnixMilli(),
		CleanedAtMs: artifactOptionalMillis(rec.CleanedAt), MetadataJson: string(data),
	})
}

func (s *Store) GetManagedArtifact(ctx context.Context, artifactID string) (spi.ManagedArtifactRecord, error) {
	row, err := s.readQueries.GetManagedArtifact(ctx, artifactID)
	if errors.Is(err, sql.ErrNoRows) {
		return spi.ManagedArtifactRecord{}, spi.ErrManagedArtifactNotFound
	}
	if err != nil {
		return spi.ManagedArtifactRecord{}, err
	}
	return decodeManagedArtifact(row)
}

func (s *Store) ListManagedArtifacts(ctx context.Context, f spi.ManagedArtifactFilter) ([]spi.ManagedArtifactRecord, error) {
	rows, err := s.readQueries.ListManagedArtifacts(ctx, sqlcgen.ListManagedArtifactsParams{
		Kind:           sql.NullInt64{Int64: int64(f.Kind), Valid: f.Kind != pb.ManagedArtifactKind_MANAGED_ARTIFACT_KIND_UNSPECIFIED},
		Status:         sql.NullInt64{Int64: int64(f.Status), Valid: f.Status != pb.ManagedArtifactStatus_MANAGED_ARTIFACT_STATUS_UNSPECIFIED},
		RunID:          sql.NullString{String: f.RunID, Valid: f.RunID != ""},
		IncludeCleaned: f.IncludeCleaned,
		CleanedStatus:  int64(cleanedArtifactStatus),
		Limit:          artifactQueryLimit(f.Limit),
	})
	if err != nil {
		return nil, err
	}
	out := make([]spi.ManagedArtifactRecord, 0, len(rows))
	for _, row := range rows {
		rec, err := decodeManagedArtifact(row)
		if err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	return out, nil
}

func (s *Store) UpdateManagedArtifactStatus(ctx context.Context, artifactID string, status pb.ManagedArtifactStatus, updatedAt time.Time) error {
	if updatedAt.IsZero() {
		updatedAt = time.Now()
	}
	count, err := s.writeQueries.UpdateManagedArtifactStatus(ctx, sqlcgen.UpdateManagedArtifactStatusParams{
		ArtifactID: artifactID, Status: int64(status), UpdatedAtMs: updatedAt.UnixMilli(),
		Cleaned: status == cleanedArtifactStatus,
	})
	if err == nil && count == 0 {
		return spi.ErrManagedArtifactNotFound
	}
	return err
}

func (s *Store) UpsertWorkspaceSnapshot(ctx context.Context, rec spi.WorkspaceSnapshotRecord) error {
	if rec.SnapshotID == "" {
		return errors.New("snapshot ID is required")
	}
	data, err := json.Marshal(rec.Metadata)
	if err != nil {
		return fmt.Errorf("encode snapshot metadata: %w", err)
	}
	if rec.CreatedAt.IsZero() {
		rec.CreatedAt = time.Now()
	}
	return s.writeQueries.UpsertWorkspaceSnapshot(ctx, sqlcgen.UpsertWorkspaceSnapshotParams{
		SnapshotID: rec.SnapshotID, RunID: rec.RunID, SessionID: rec.SessionID,
		WorkspaceDriver: rec.WorkspaceDriver, StorageDriver: rec.StorageDriver, ArtifactKey: rec.ArtifactKey,
		ArtifactUri: rec.ArtifactURI, Sha256: rec.SHA256, SizeBytes: rec.SizeBytes, BaseSha: rec.BaseSHA, HeadSha: rec.HeadSHA,
		Branch: rec.Branch, ShadowGit: rec.ShadowGit, HasUncommitted: rec.HasUncommitted,
		CreatedAtMs: rec.CreatedAt.UnixMilli(), ExpiresAtMs: artifactOptionalMillis(rec.ExpiresAt), MetadataJson: string(data),
	})
}

func (s *Store) GetWorkspaceSnapshot(ctx context.Context, snapshotID string) (spi.WorkspaceSnapshotRecord, error) {
	row, err := s.readQueries.GetWorkspaceSnapshot(ctx, snapshotID)
	if errors.Is(err, sql.ErrNoRows) {
		return spi.WorkspaceSnapshotRecord{}, spi.ErrWorkspaceSnapshotNotFound
	}
	if err != nil {
		return spi.WorkspaceSnapshotRecord{}, err
	}
	return decodeWorkspaceSnapshot(row)
}

func (s *Store) ListWorkspaceSnapshots(ctx context.Context, runID string, limit int64) ([]spi.WorkspaceSnapshotRecord, error) {
	rows, err := s.readQueries.ListWorkspaceSnapshots(ctx, sqlcgen.ListWorkspaceSnapshotsParams{
		RunID: sql.NullString{String: runID, Valid: runID != ""}, Limit: artifactQueryLimit(limit),
	})
	if err != nil {
		return nil, err
	}
	return decodeWorkspaceSnapshots(rows)
}

func (s *Store) ListExpiredWorkspaceSnapshots(ctx context.Context, cutoff time.Time, limit int64) ([]spi.WorkspaceSnapshotRecord, error) {
	rows, err := s.readQueries.ListExpiredWorkspaceSnapshots(ctx, sqlcgen.ListExpiredWorkspaceSnapshotsParams{
		CutoffMs: sql.NullInt64{Int64: cutoff.UnixMilli(), Valid: true},
		Limit:    artifactQueryLimit(limit),
	})
	if err != nil {
		return nil, err
	}
	return decodeWorkspaceSnapshots(rows)
}

func (s *Store) DeleteWorkspaceSnapshot(ctx context.Context, snapshotID string) error {
	return s.writeQueries.DeleteWorkspaceSnapshot(ctx, snapshotID)
}

func decodeManagedArtifact(row sqlcgen.ManagedArtifact) (spi.ManagedArtifactRecord, error) {
	rec := spi.ManagedArtifactRecord{
		ArtifactID: row.ArtifactID, Kind: pb.ManagedArtifactKind(row.Kind), Status: pb.ManagedArtifactStatus(row.Status),
		RunID: row.RunID, SessionID: row.SessionID, Driver: row.Driver, Path: row.Path, Managed: row.Managed,
		SizeBytes: row.SizeBytes, SHA256: row.Sha256, ExistsOnDisk: row.ExistsOnDisk,
		CreatedAt: time.UnixMilli(row.CreatedAtMs).UTC(), UpdatedAt: time.UnixMilli(row.UpdatedAtMs).UTC(),
		CleanedAt: artifactOptionalTime(row.CleanedAtMs),
	}
	if err := json.Unmarshal([]byte(row.MetadataJson), &rec.Metadata); err != nil {
		return spi.ManagedArtifactRecord{}, fmt.Errorf("decode artifact metadata: %w", err)
	}
	return rec, nil
}

func decodeWorkspaceSnapshot(row sqlcgen.WorkspaceSnapshot) (spi.WorkspaceSnapshotRecord, error) {
	rec := spi.WorkspaceSnapshotRecord{
		SnapshotID: row.SnapshotID, RunID: row.RunID, SessionID: row.SessionID,
		WorkspaceDriver: row.WorkspaceDriver, StorageDriver: row.StorageDriver, ArtifactKey: row.ArtifactKey,
		ArtifactURI: row.ArtifactUri, SHA256: row.Sha256, SizeBytes: row.SizeBytes, BaseSHA: row.BaseSha, HeadSHA: row.HeadSha,
		Branch: row.Branch, ShadowGit: row.ShadowGit, HasUncommitted: row.HasUncommitted,
		CreatedAt: time.UnixMilli(row.CreatedAtMs).UTC(), ExpiresAt: artifactOptionalTime(row.ExpiresAtMs),
	}
	if err := json.Unmarshal([]byte(row.MetadataJson), &rec.Metadata); err != nil {
		return spi.WorkspaceSnapshotRecord{}, fmt.Errorf("decode snapshot metadata: %w", err)
	}
	return rec, nil
}

func decodeWorkspaceSnapshots(rows []sqlcgen.WorkspaceSnapshot) ([]spi.WorkspaceSnapshotRecord, error) {
	out := make([]spi.WorkspaceSnapshotRecord, 0, len(rows))
	for _, row := range rows {
		rec, err := decodeWorkspaceSnapshot(row)
		if err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	return out, nil
}

func artifactQueryLimit(limit int64) int64 {
	if limit <= 0 {
		return 200
	}
	return min(limit, 1000)
}

func artifactOptionalMillis(t *time.Time) sql.NullInt64 {
	if t == nil {
		return sql.NullInt64{}
	}
	return sql.NullInt64{Int64: t.UnixMilli(), Valid: true}
}

func artifactOptionalTime(ms sql.NullInt64) *time.Time {
	if !ms.Valid {
		return nil
	}
	t := time.UnixMilli(ms.Int64).UTC()
	return &t
}
