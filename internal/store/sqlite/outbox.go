package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/store/sqlite/sqlcgen"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
)

func (s *Store) EnqueueTerminal(ctx context.Context, req *agentdv1.CompleteRunRequest) error {
	return enqueueTerminal(ctx, s.writeQueries, req)
}

func enqueueTerminal(ctx context.Context, q *sqlcgen.Queries, req *agentdv1.CompleteRunRequest) error {
	raw, err := proto.Marshal(req)
	if err != nil {
		return fmt.Errorf("marshal CompleteRunRequest: %w", err)
	}
	now := time.Now().UTC().Format(time.RFC3339Nano)
	return q.EnqueueTerminalOutbox(ctx, sqlcgen.EnqueueTerminalOutboxParams{
		RunID:         req.GetRunId(),
		LeaseEpoch:    req.GetLeaseEpoch(),
		PayloadProto:  raw,
		NextAttemptAt: now,
		CreatedAt:     now,
		UpdatedAt:     now,
	})
}

func (s *Store) ListPendingTerminals(ctx context.Context, limit int64) ([]*agentdv1.CompleteRunRequest, error) {
	if limit <= 0 {
		limit = 32
	}
	now := time.Now().UTC().Format(time.RFC3339Nano)
	rows, err := s.readQueries.ListPendingTerminalOutbox(ctx, sqlcgen.ListPendingTerminalOutboxParams{
		DueAt:    now,
		RowLimit: limit,
	})
	if err != nil {
		return nil, err
	}
	attempts, err := decodeTerminalAttempts(rows)
	if err != nil {
		return nil, err
	}
	out := make([]*agentdv1.CompleteRunRequest, 0, len(attempts))
	for _, attempt := range attempts {
		out = append(out, attempt.Request)
	}
	return out, nil
}

func (s *Store) ListReadyTerminalAttempts(ctx context.Context, limit int64) ([]spi.TerminalAttempt, error) {
	if limit <= 0 {
		limit = 32
	}
	rows, err := s.readQueries.ListReadyTerminalOutbox(ctx, sqlcgen.ListReadyTerminalOutboxParams{
		DueAt:    time.Now().UTC().Format(time.RFC3339Nano),
		RowLimit: limit,
	})
	if err != nil {
		return nil, err
	}
	return decodeTerminalAttempts(rows)
}

func decodeTerminalAttempts(rows []sqlcgen.TerminalOutbox) ([]spi.TerminalAttempt, error) {
	out := make([]spi.TerminalAttempt, 0, len(rows))
	for _, row := range rows {
		var req agentdv1.CompleteRunRequest
		if err := proto.Unmarshal(row.PayloadProto, &req); err != nil {
			return nil, fmt.Errorf("unmarshal CompleteRunRequest run=%s: %w", row.RunID, err)
		}
		req.LeaseEpoch = row.LeaseEpoch
		out = append(out, spi.TerminalAttempt{Request: &req, Failures: row.AttemptCount})
	}
	return out, nil
}

func (s *Store) MarkTerminalAcked(ctx context.Context, runID string) error {
	now := time.Now().UTC().Format(time.RFC3339Nano)
	return s.writeQueries.MarkTerminalOutboxAcked(ctx, sqlcgen.MarkTerminalOutboxAckedParams{
		UpdatedAt: now,
		RunID:     runID,
	})
}

func (s *Store) IsTerminalAcked(ctx context.Context, runID string) (bool, error) {
	status, err := s.readQueries.GetTerminalOutboxStatus(ctx, runID)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return status == "acked", nil
}

func (s *Store) RecordTerminalFailure(ctx context.Context, runID, errMsg string, quarantine bool, retryAfter time.Duration) error {
	now := time.Now().UTC()
	status := "pending"
	if quarantine {
		status = "quarantined"
	}
	return s.writeQueries.RecordTerminalOutboxFailure(ctx, sqlcgen.RecordTerminalOutboxFailureParams{
		Status:        status,
		LastError:     errMsg,
		NextAttemptAt: now.Add(retryAfter).Format(time.RFC3339Nano),
		UpdatedAt:     now.Format(time.RFC3339Nano),
		RunID:         runID,
	})
}
