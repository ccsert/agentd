package sqlite

import (
	"context"
	"time"

	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/store/sqlite/sqlcgen"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

func (s *Store) ListLeasedRuns(ctx context.Context, limit int64) ([]spi.LeasedRun, error) {
	if limit <= 0 {
		limit = 256
	}
	rows, err := s.queries.ListLeasedRuns(ctx, limit)
	if err != nil {
		return nil, err
	}
	runs := make([]spi.LeasedRun, 0, len(rows))
	for _, row := range rows {
		runs = append(runs, spi.LeasedRun{RunID: row.RunID, LeaseEpoch: row.LeaseEpoch})
	}
	return runs, nil
}

func (s *Store) RenewRunLease(ctx context.Context, runID string, previous, current int64) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	q := s.queries.WithTx(tx)
	updated, err := q.UpdateRunLease(ctx, sqlcgen.UpdateRunLeaseParams{
		RunID: runID, PreviousEpoch: previous, NewEpoch: current,
	})
	if err != nil || updated == 0 {
		return err
	}
	if err := q.UpdatePendingTerminalLease(ctx, sqlcgen.UpdatePendingTerminalLeaseParams{
		RunID: runID, PreviousEpoch: previous, NewEpoch: current,
	}); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) FinishRun(ctx context.Context, rec spi.RunRecord, terminal *agentdv1.RecordEnvelope, report *agentdv1.CompleteRunRequest, fenced bool) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	q := s.queries.WithTx(tx)
	if err := upsertRun(ctx, q, rec); err != nil {
		return err
	}
	if err := appendRecord(ctx, q, terminal); err != nil {
		return err
	}
	if report != nil {
		if err := enqueueTerminal(ctx, q, report); err != nil {
			return err
		}
	}
	if fenced {
		now := time.Now().UTC().Format(time.RFC3339Nano)
		// Retire the upload cursors while preserving the local WAL for replay.
		if err := q.RetireRunStreams(ctx, sqlcgen.RetireRunStreamsParams{RunID: rec.RunID, UpdatedAt: now}); err != nil {
			return err
		}
		if err := q.QuarantinePendingTerminal(ctx, sqlcgen.QuarantinePendingTerminalParams{
			RunID: rec.RunID, LeaseEpoch: rec.LeaseEpoch, UpdatedAt: now,
		}); err != nil {
			return err
		}
	}
	return tx.Commit()
}
