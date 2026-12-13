package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/store/sqlite/sqlcgen"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
)

// SaveCommandResultForAck stores the redacted result once, alongside a
// delivery reference. Its original command ID is only used for lookup.
func (s *Store) SaveCommandResultForAck(ctx context.Context, result *pb.CommandResult, commandID, target string, epoch int64, due time.Time) error {
	if commandID == "" || result.GetCommandId() == "" || result.GetRunId() == "" || target == "" || epoch < 0 {
		return errors.New("invalid command acknowledgment identity")
	}
	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	q := s.writeQueries.WithTx(tx)
	key := commandReceiptKey(commandID)
	// Match GetCommandResult's lookup, including legacy receipts. Replayed
	// commands must not reset backoff, retarget or resurrect an acknowledgment.
	for _, id := range []string{key, commandID} {
		prior, err := q.GetCommandDedup(ctx, id)
		switch {
		case errors.Is(err, sql.ErrNoRows):
			continue
		case err != nil:
			return err
		case prior.RunID != result.GetRunId():
			return errors.New("command_id belongs to a different run")
		default:
			return nil
		}
	}
	raw, err := proto.Marshal(result)
	if err != nil {
		return fmt.Errorf("marshal command result: %w", err)
	}
	if err := q.SavePolledCommand(ctx, sqlcgen.SavePolledCommandParams{
		CommandID: key, RunID: result.GetRunId(), ResultProto: raw,
		ProcessedAt: time.Now().UTC().Format(time.RFC3339Nano),
		AckTarget:   target, AckLeaseEpoch: epoch,
	}); err != nil {
		return err
	}
	if err := q.EnqueueCommandAck(ctx, sqlcgen.EnqueueCommandAckParams{
		CommandID: key, Target: target, LeaseEpoch: epoch, NextAttemptMs: due.UnixMilli(),
	}); err != nil {
		return err
	}
	return tx.Commit()
}

func decodeCommandAck(key, runID string, epoch, failures int64, data []byte) (spi.CommandAck, error) {
	result := &pb.CommandResult{}
	if err := proto.Unmarshal(data, result); err != nil {
		return spi.CommandAck{}, fmt.Errorf("unmarshal command acknowledgment: %w", err)
	}
	if result.GetRunId() == "" || result.GetRunId() != runID || result.GetCommandId() == "" {
		return spi.CommandAck{}, errors.New("invalid stored command acknowledgment identity")
	}
	return spi.CommandAck{Key: key, Result: result, LeaseEpoch: epoch, Failures: failures}, nil
}

func (s *Store) GetCommandAck(ctx context.Context, key string) (string, spi.CommandAck, bool, error) {
	row, err := s.readQueries.GetCommandAck(ctx, key)
	if errors.Is(err, sql.ErrNoRows) {
		return "", spi.CommandAck{}, false, nil
	}
	if err != nil {
		return "", spi.CommandAck{}, false, err
	}
	ack, err := decodeCommandAck(key, row.RunID, row.AckLeaseEpoch, row.Failures, row.ResultProto)
	if err != nil {
		return "", spi.CommandAck{}, false, err
	}
	return row.AckTarget, ack, true, nil
}

func (s *Store) ListCommandAcks(ctx context.Context, target string, now time.Time, limit int64) ([]spi.CommandAck, error) {
	if limit <= 0 {
		limit = 32
	}
	rows, err := s.readQueries.ListCommandAcks(ctx, sqlcgen.ListCommandAcksParams{
		Target: target, NowMs: now.UnixMilli(), RowLimit: limit,
	})
	if err != nil {
		return nil, err
	}
	acks := make([]spi.CommandAck, 0, len(rows))
	for _, row := range rows {
		ack, err := decodeCommandAck(row.CommandID, row.RunID, row.LeaseEpoch, row.Failures, row.ResultProto)
		if err != nil {
			return nil, err
		}
		acks = append(acks, ack)
	}
	return acks, nil
}

// Use the stored key, never the potentially redacted protocol ID. A late
// retry after removal cannot create a new entry or update another lease.
func (s *Store) RetryCommandAck(ctx context.Context, target, key string, epoch int64, due time.Time) error {
	return s.writeQueries.RetryCommandAck(ctx, sqlcgen.RetryCommandAckParams{
		Target: target, CommandID: key, LeaseEpoch: epoch, NextAttemptMs: due.UnixMilli(),
	})
}

func (s *Store) RemoveCommandAck(ctx context.Context, target, key string, epoch int64) error {
	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	q := s.writeQueries.WithTx(tx)
	removed, err := q.RemoveCommandAck(ctx, sqlcgen.RemoveCommandAckParams{
		Target: target, CommandID: key, LeaseEpoch: epoch,
	})
	if err != nil {
		return err
	}
	// The receipt can outlive its run. Only the matching delivery may release
	// that last copy. Normal deduplication stays until run history expires.
	if removed != 0 {
		if err := q.DeleteDeferredReceipt(ctx, key); err != nil {
			return err
		}
	}
	return tx.Commit()
}
