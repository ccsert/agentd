package sqlite

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"sort"
	"time"

	"agentd.dev/agentd/db"
	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/store/sqlite/sqlcgen"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
	_ "modernc.org/sqlite"
)

var _ spi.Store = (*Store)(nil)

// Store is the single production persistence layer implementing spi.Store over
// pure-Go SQLite in WAL mode (modernc.org/sqlite + sqlcgen).
type Store struct {
	db      *sql.DB
	queries *sqlcgen.Queries
}

func Open(ctx context.Context, dbPath string) (*Store, error) {
	if dbPath != ":memory:" {
		if err := os.MkdirAll(filepath.Dir(dbPath), 0o700); err != nil {
			return nil, fmt.Errorf("create state dir: %w", err)
		}
	}
	dsn := dbPath
	if dbPath != ":memory:" {
		dsn = fmt.Sprintf("file:%s?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=synchronous(NORMAL)&_pragma=foreign_keys(ON)", dbPath)
	}
	sqlDB, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open sqlite %s: %w", dbPath, err)
	}
	sqlDB.SetMaxOpenConns(1)

	if err := runMigrations(ctx, sqlDB); err != nil {
		_ = sqlDB.Close()
		return nil, err
	}
	return &Store{
		db:      sqlDB,
		queries: sqlcgen.New(sqlDB),
	}, nil
}

func (s *Store) Close() error { return s.db.Close() }

func runMigrations(ctx context.Context, sqlDB *sql.DB) error {
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (name TEXT PRIMARY KEY)`); err != nil {
		return fmt.Errorf("create migration history: %w", err)
	}
	entries, err := fs.ReadDir(db.MigrationsFS, "migrations")
	if err != nil {
		return fmt.Errorf("read embedded migrations: %w", err)
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		if !e.IsDir() {
			names = append(names, e.Name())
		}
	}
	sort.Strings(names)
	for _, name := range names {
		raw, err := db.MigrationsFS.ReadFile("migrations/" + name)
		if err != nil {
			return fmt.Errorf("read migration %s: %w", name, err)
		}
		if err := applyMigration(ctx, sqlDB, name, raw); err != nil {
			return fmt.Errorf("apply migration %s: %w", name, err)
		}
	}
	return nil
}

func applyMigration(ctx context.Context, sqlDB *sql.DB, name string, raw []byte) error {
	tx, err := sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, `INSERT INTO schema_migrations (name) VALUES (?) ON CONFLICT DO NOTHING`, name)
	if err != nil {
		return err
	}
	inserted, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if inserted != 0 {
		if _, err := tx.ExecContext(ctx, string(raw)); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *Store) UpsertMachineState(ctx context.Context, profile, machineID, endpoint string) error {
	now := time.Now().UTC().Format(time.RFC3339Nano)
	return s.queries.UpsertMachineState(ctx, sqlcgen.UpsertMachineStateParams{
		ProfileName:          profile,
		MachineID:            machineID,
		ControlPlaneEndpoint: endpoint,
		RegisteredAt:         now,
		UpdatedAt:            now,
	})
}

func (s *Store) GetMachineID(ctx context.Context, profile string) (string, bool, error) {
	row, err := s.queries.GetMachineState(ctx, profile)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return row.MachineID, true, nil
}

func (s *Store) UpsertRun(ctx context.Context, rec spi.RunRecord) error {
	return upsertRun(ctx, s.queries, rec)
}

func upsertRun(ctx context.Context, q *sqlcgen.Queries, rec spi.RunRecord) error {
	started := rec.StartedAt
	if started.IsZero() {
		started = time.Now().UTC()
	}
	updated := rec.UpdatedAt
	if updated.IsZero() {
		updated = time.Now().UTC()
	}
	var completed sql.NullString
	if rec.CompletedAt != nil {
		completed = sql.NullString{String: rec.CompletedAt.UTC().Format(time.RFC3339Nano), Valid: true}
	}
	return q.UpsertRun(ctx, sqlcgen.UpsertRunParams{
		RunID:               rec.RunID,
		SessionID:           rec.SessionID,
		RuntimeID:           rec.RuntimeID,
		StreamID:            rec.StreamID,
		LeaseEpoch:          rec.LeaseEpoch,
		State:               stateToString(rec.State),
		CleanupState:        cleanupToString(rec.CleanupState),
		NativeSessionHandle: rec.NativeSessionHandle,
		Workdir:             rec.Workdir,
		StartedAt:           started.UTC().Format(time.RFC3339Nano),
		UpdatedAt:           updated.UTC().Format(time.RFC3339Nano),
		CompletedAt:         completed,
	})
}

func (s *Store) GetRun(ctx context.Context, runID string) (spi.RunRecord, error) {
	row, err := s.queries.GetRun(ctx, runID)
	if errors.Is(err, sql.ErrNoRows) {
		return spi.RunRecord{}, spi.ErrRunNotFound
	}
	if err != nil {
		return spi.RunRecord{}, err
	}
	return toRunRecord(row), nil
}

func toRunRecord(row sqlcgen.Run) spi.RunRecord {
	rec := spi.RunRecord{
		RunID:               row.RunID,
		SessionID:           row.SessionID,
		RuntimeID:           row.RuntimeID,
		StreamID:            row.StreamID,
		LeaseEpoch:          row.LeaseEpoch,
		State:               parseRunState(row.State),
		CleanupState:        parseCleanupState(row.CleanupState),
		NativeSessionHandle: row.NativeSessionHandle,
		Workdir:             row.Workdir,
	}
	rec.StartedAt, _ = time.Parse(time.RFC3339Nano, row.StartedAt)
	rec.UpdatedAt, _ = time.Parse(time.RFC3339Nano, row.UpdatedAt)
	if row.CompletedAt.Valid {
		if t, err := time.Parse(time.RFC3339Nano, row.CompletedAt.String); err == nil {
			rec.CompletedAt = &t
		}
	}
	return rec
}

func (s *Store) ListHeldRunIDs(ctx context.Context, limit int64) ([]string, error) {
	if limit <= 0 {
		limit = 256
	}
	return s.queries.ListHeldRunIDs(ctx, limit)
}

func (s *Store) CreateEventStream(ctx context.Context, streamID, parentStreamID, runID, sessionID string) error {
	now := time.Now().UTC().Format(time.RFC3339Nano)
	return s.queries.CreateEventStream(ctx, sqlcgen.CreateEventStreamParams{
		StreamID:       streamID,
		ParentStreamID: parentStreamID,
		RunID:          runID,
		SessionID:      sessionID,
		CreatedAt:      now,
		UpdatedAt:      now,
	})
}

func (s *Store) AppendRecord(ctx context.Context, env *agentdv1.RecordEnvelope) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	q := s.queries.WithTx(tx)

	if err := appendRecord(ctx, q, env); err != nil {
		return err
	}
	return tx.Commit()
}

func appendRecord(ctx context.Context, q *sqlcgen.Queries, env *agentdv1.RecordEnvelope) error {
	raw, err := proto.Marshal(env)
	if err != nil {
		return fmt.Errorf("marshal RecordEnvelope: %w", err)
	}
	now := time.Now().UTC().Format(time.RFC3339Nano)
	observed := now
	if env.GetObservedAt() != nil {
		observed = env.GetObservedAt().AsTime().UTC().Format(time.RFC3339Nano)
	}
	redacted := int64(0)
	if env.GetRedacted() {
		redacted = 1
	}

	if err := q.AppendEventWAL(ctx, sqlcgen.AppendEventWALParams{
		StreamID:     env.GetStreamId(),
		Seq:          int64(env.GetSeq()),
		RunID:        env.GetRunId(),
		SessionID:    env.GetSessionId(),
		ObservedAt:   observed,
		Redacted:     redacted,
		PayloadProto: raw,
	}); err != nil {
		return err
	}
	if err := q.AdvanceStreamLatestSeq(ctx, sqlcgen.AdvanceStreamLatestSeqParams{
		LatestSeq:   int64(env.GetSeq()),
		LatestSeq_2: int64(env.GetSeq()),
		UpdatedAt:   now,
		StreamID:    env.GetStreamId(),
	}); err != nil {
		return err
	}
	return nil
}

func (s *Store) ListUnackedEventStreams(ctx context.Context, limit int64) ([]spi.UnackedStream, error) {
	if limit <= 0 {
		limit = 64
	}
	rows, err := s.queries.ListUnackedEventStreams(ctx, limit)
	if err != nil {
		return nil, err
	}
	streams := make([]spi.UnackedStream, 0, len(rows))
	for _, row := range rows {
		streams = append(streams, spi.UnackedStream{
			StreamID: row.StreamID, RunID: row.RunID, SessionID: row.SessionID,
			LatestSeq: uint64(row.LatestSeq), AckedSeq: uint64(row.AckedSeq), LeaseEpoch: row.LeaseEpoch,
		})
	}
	return streams, nil
}

func (s *Store) ListRecordsAfter(ctx context.Context, streamID string, afterSeq uint64, limit int64) ([]*agentdv1.RecordEnvelope, error) {
	if afterSeq > math.MaxInt64 {
		return nil, errors.New("record cursor exceeds SQLite integer range")
	}
	if limit <= 0 {
		limit = 200
	}
	rows, err := s.queries.ListEventsAfterSeq(ctx, sqlcgen.ListEventsAfterSeqParams{
		StreamID: streamID,
		Seq:      int64(afterSeq),
		Limit:    limit,
	})
	if err != nil {
		return nil, err
	}
	out := make([]*agentdv1.RecordEnvelope, 0, len(rows))
	for _, row := range rows {
		var env agentdv1.RecordEnvelope
		if err := proto.Unmarshal(row.PayloadProto, &env); err != nil {
			return nil, fmt.Errorf("unmarshal RecordEnvelope seq=%d: %w", row.Seq, err)
		}
		out = append(out, &env)
	}
	return out, nil
}

func (s *Store) AdvanceAckedSeq(ctx context.Context, streamID string, ackedSeq uint64) error {
	now := time.Now().UTC().Format(time.RFC3339Nano)
	return s.queries.AdvanceStreamAckedSeq(ctx, sqlcgen.AdvanceStreamAckedSeqParams{
		AckedSeq:  int64(ackedSeq),
		UpdatedAt: now,
		StreamID:  streamID,
	})
}

func (s *Store) GetStreamRunID(ctx context.Context, streamID string) (string, error) {
	row, err := s.queries.GetEventStream(ctx, streamID)
	if errors.Is(err, sql.ErrNoRows) {
		return "", spi.ErrRunNotFound
	}
	return row.RunID, err
}

func (s *Store) GetStreamCursor(ctx context.Context, streamID string) (latestSeq, ackedSeq uint64, err error) {
	row, err := s.queries.GetEventStream(ctx, streamID)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, 0, spi.ErrStreamNotFound
	}
	if err != nil {
		return 0, 0, err
	}
	return uint64(row.LatestSeq), uint64(row.AckedSeq), nil
}

func (s *Store) GetCommandResult(ctx context.Context, commandID string) (*agentdv1.CommandResult, bool, error) {
	row, err := s.queries.GetCommandDedup(ctx, commandReceiptKey(commandID))
	if errors.Is(err, sql.ErrNoRows) {
		row, err = s.queries.GetCommandDedup(ctx, commandID)
	}
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	var res agentdv1.CommandResult
	if err := proto.Unmarshal(row.ResultProto, &res); err != nil {
		return nil, false, err
	}
	return &res, true, nil
}

func (s *Store) SaveCommandResult(ctx context.Context, res *agentdv1.CommandResult, key ...string) error {
	raw, err := proto.Marshal(res)
	if err != nil {
		return err
	}
	now := time.Now().UTC().Format(time.RFC3339Nano)
	id := res.GetCommandId()
	if len(key) > 0 {
		id = key[0]
	}
	return s.queries.SaveCommandDedup(ctx, sqlcgen.SaveCommandDedupParams{
		CommandID:   commandReceiptKey(id),
		RunID:       res.GetRunId(),
		ResultProto: raw,
		ProcessedAt: now,
	})
}

func commandReceiptKey(id string) string {
	return fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(id)))
}

func stateToString(s agentdv1.RunState) string {
	switch s {
	case agentdv1.RunState_RUN_STATE_QUEUED:
		return "queued"
	case agentdv1.RunState_RUN_STATE_CLAIMED:
		return "claimed"
	case agentdv1.RunState_RUN_STATE_RUNNING:
		return "running"
	case agentdv1.RunState_RUN_STATE_WAITING_INTERACTION:
		return "waiting_interaction"
	case agentdv1.RunState_RUN_STATE_SUCCEEDED:
		return "succeeded"
	case agentdv1.RunState_RUN_STATE_FAILED:
		return "failed"
	case agentdv1.RunState_RUN_STATE_CANCELLED:
		return "cancelled"
	case agentdv1.RunState_RUN_STATE_UNKNOWN_RECONCILING:
		return "unknown_reconciling"
	default:
		return "unspecified"
	}
}

func parseRunState(s string) agentdv1.RunState {
	switch s {
	case "queued":
		return agentdv1.RunState_RUN_STATE_QUEUED
	case "claimed":
		return agentdv1.RunState_RUN_STATE_CLAIMED
	case "running":
		return agentdv1.RunState_RUN_STATE_RUNNING
	case "waiting_interaction":
		return agentdv1.RunState_RUN_STATE_WAITING_INTERACTION
	case "succeeded":
		return agentdv1.RunState_RUN_STATE_SUCCEEDED
	case "failed":
		return agentdv1.RunState_RUN_STATE_FAILED
	case "cancelled":
		return agentdv1.RunState_RUN_STATE_CANCELLED
	case "unknown_reconciling":
		return agentdv1.RunState_RUN_STATE_UNKNOWN_RECONCILING
	default:
		return agentdv1.RunState_RUN_STATE_UNSPECIFIED
	}
}

func cleanupToString(c agentdv1.CleanupState) string {
	switch c {
	case agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED:
		return "confirmed"
	case agentdv1.CleanupState_CLEANUP_STATE_TIMEOUT:
		return "timeout"
	case agentdv1.CleanupState_CLEANUP_STATE_UNKNOWN:
		return "unknown"
	default:
		return "unspecified"
	}
}

func parseCleanupState(s string) agentdv1.CleanupState {
	switch s {
	case "confirmed":
		return agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED
	case "timeout":
		return agentdv1.CleanupState_CLEANUP_STATE_TIMEOUT
	case "unknown":
		return agentdv1.CleanupState_CLEANUP_STATE_UNKNOWN
	default:
		return agentdv1.CleanupState_CLEANUP_STATE_UNSPECIFIED
	}
}
