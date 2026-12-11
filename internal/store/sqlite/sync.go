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
	rows, err := s.readQueries.ListLeasedRuns(ctx, limit)
	if err != nil {
		return nil, err
	}
	runs := make([]spi.LeasedRun, 0, len(rows))
	for _, row := range rows {
		runs = append(runs, spi.LeasedRun{RunID: row.RunID, LeaseEpoch: row.LeaseEpoch})
	}
	return runs, nil
}

func (s *Store) ListInterruptedRuns(ctx context.Context, limit int64) ([]spi.RunRecord, error) {
	if limit <= 0 {
		limit = 128
	}
	return interruptedRunRecords(s.readQueries.ListInterruptedRuns(ctx, limit))
}

func (s *Store) ListInterruptedRunsAfter(ctx context.Context, after spi.RunRecord, limit int64) ([]spi.RunRecord, error) {
	if limit <= 0 {
		limit = 128
	}
	startedAt := after.StartedAt.UTC().Format(time.RFC3339Nano)
	return interruptedRunRecords(s.readQueries.ListInterruptedRunsAfter(ctx, sqlcgen.ListInterruptedRunsAfterParams{
		StartedAt: startedAt, StartedAt_2: startedAt, RunID: after.RunID, Limit: limit,
	}))
}

func interruptedRunRecords(rows []sqlcgen.Run, err error) ([]spi.RunRecord, error) {
	if err != nil {
		return nil, err
	}
	runs := make([]spi.RunRecord, 0, len(rows))
	for _, row := range rows {
		runs = append(runs, toRunRecord(row))
	}
	return runs, nil
}

func (s *Store) RenewRunLease(ctx context.Context, runID string, previous, current int64) error {
	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	q := s.writeQueries.WithTx(tx)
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

func (s *Store) FinishRun(ctx context.Context, rec spi.RunRecord, terminal *agentdv1.RecordEnvelope, report *agentdv1.CompleteRunRequest, fenced bool, metadata ...spi.TerminalRunMetadata) error {
	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	q := s.writeQueries.WithTx(tx)
	if err := upsertRun(ctx, q, rec); err != nil {
		return err
	}
	if err := q.ClearPendingRunInteractions(ctx, sqlcgen.ClearPendingRunInteractionsParams{RunID: rec.RunID, StreamID: rec.StreamID}); err != nil {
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
	now := time.Now().UTC().Format(time.RFC3339Nano)
	updated := false
	if len(metadata) > 0 {
		meta, found, err := getRunHybridMeta(ctx, q, rec.RunID)
		if err != nil {
			return err
		}
		if found {
			meta.FinalSummary = metadata[0].FinalSummary
			if ws := metadata[0].WorkspaceSummary; ws != nil {
				if meta.WorkspaceSummary == nil {
					meta.WorkspaceSummary = ws
				} else {
					meta.WorkspaceSummary.CheckoutBranch = ws.GetCheckoutBranch()
					meta.WorkspaceSummary.HeadSha = ws.GetHeadSha()
					if ws.GetWorkspaceRef() != "" {
						meta.WorkspaceSummary.WorkspaceRef = ws.GetWorkspaceRef()
					}
					if ws.GetDiffStats() != nil {
						meta.WorkspaceSummary.DiffStats = ws.GetDiffStats()
					}
				}
			}
			if len(metadata[0].AppliedSkills) > 0 {
				meta.AppliedSkills = metadata[0].AppliedSkills
			}
			if metadata[0].StructuredOutput != nil {
				meta.StructuredOutput = metadata[0].StructuredOutput
			}
			if metadata[0].RecoveryHandoff != nil {
				meta.RecoveryHandoff = metadata[0].RecoveryHandoff
			}
			if err := upsertRunHybridMeta(ctx, q, meta); err != nil {
				return err
			}
			updated = true
		}
	}
	if !updated {
		if err := q.BumpRunHybridSyncRevision(ctx, sqlcgen.BumpRunHybridSyncRevisionParams{UpdatedAt: now, RunID: rec.RunID}); err != nil {
			return err
		}
	}
	if fenced {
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
