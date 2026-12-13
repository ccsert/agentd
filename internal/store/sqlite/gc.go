package sqlite

import (
	"context"
	"database/sql"
	"time"

	"agentd.dev/agentd/internal/store/sqlite/sqlcgen"
)

func (s *Store) ListActiveWorkdirs(ctx context.Context, limit int64) ([]string, error) {
	return s.readQueries.ListActiveWorkdirs(ctx, max(1, limit))
}

func (s *Store) PruneExpiredTerminalRuns(ctx context.Context, cutoff time.Time, dryRun bool, limit int64) (int64, int64, error) {
	db, queries := s.writeDB, s.writeQueries
	if dryRun {
		db, queries = s.readDB, s.readQueries
	}
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: dryRun})
	if err != nil {
		return 0, 0, err
	}
	defer tx.Rollback()
	q := queries.WithTx(tx)
	ids, err := q.ListExpiredTerminalRunIDs(ctx, sqlcgen.ListExpiredTerminalRunIDsParams{
		Cutoff: cutoff.UTC().Format(time.RFC3339Nano), RowLimit: min(max(1, limit), 1000),
	})
	if err != nil {
		return 0, 0, err
	}
	remove := []func(context.Context, string) error{
		q.DeleteRunWAL, q.DeleteRunStreams, q.DeleteRunTerminalOutbox,
		q.DeferPendingCommandReceipts, q.DeleteRunCommandReceipts,
		q.DeleteRunHybridMetadata, q.DeleteRunCreationKey, q.DeleteExpiredRun,
	}
	var records int64
	for _, id := range ids {
		count, err := q.CountRunWAL(ctx, id)
		if err != nil {
			return 0, 0, err
		}
		records += count
		if !dryRun {
			for _, deleteRows := range remove {
				if err := deleteRows(ctx, id); err != nil {
					return 0, 0, err
				}
			}
		}
	}
	if err := tx.Commit(); err != nil {
		return 0, 0, err
	}
	return int64(len(ids)), records, nil
}
