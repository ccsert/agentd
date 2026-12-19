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

var _ spi.TurnModelCommandStore = (*Store)(nil)

// SaveCommandResultWithTurnModel atomically records the command receipt and
// updates runs.interaction_policy_proto.turn_model for the matching stream,
// preserving all non-model policy fields.
func (s *Store) SaveCommandResultWithTurnModel(ctx context.Context, res *pb.CommandResult, key, streamID string, turnModel *pb.TurnModelOptions) error {
	if key == "" || res.GetCommandId() == "" || res.GetRunId() == "" || streamID == "" || turnModel == nil {
		return errors.New("invalid turn model command receipt identity")
	}
	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	q := s.writeQueries.WithTx(tx)
	receiptKey := commandReceiptKey(key)
	for _, id := range []string{receiptKey, key} {
		prior, err := q.GetCommandDedup(ctx, id)
		switch {
		case errors.Is(err, sql.ErrNoRows):
			continue
		case err != nil:
			return err
		case prior.RunID != res.GetRunId():
			return errors.New("command_id belongs to a different run")
		default:
			return nil
		}
	}
	rawResult, err := proto.Marshal(res)
	if err != nil {
		return fmt.Errorf("marshal command result: %w", err)
	}
	now := time.Now().UTC().Format(time.RFC3339Nano)
	if err := q.SaveCommandDedup(ctx, sqlcgen.SaveCommandDedupParams{
		CommandID:   receiptKey,
		RunID:       res.GetRunId(),
		ResultProto: rawResult,
		ProcessedAt: now,
	}); err != nil {
		return err
	}
	existing, err := q.GetRunInteractionPolicy(ctx, sqlcgen.GetRunInteractionPolicyParams{
		RunID:    res.GetRunId(),
		StreamID: streamID,
	})
	if errors.Is(err, sql.ErrNoRows) {
		return spi.ErrRunNotFound
	}
	if err != nil {
		return err
	}
	policy := &pb.RunInteractionPolicy{}
	if len(existing) > 0 {
		if err := proto.Unmarshal(existing, policy); err != nil {
			return fmt.Errorf("unmarshal interaction policy: %w", err)
		}
	}
	policy.TurnModel = proto.CloneOf(turnModel)
	rawPolicy, err := proto.Marshal(policy)
	if err != nil {
		return fmt.Errorf("marshal interaction policy: %w", err)
	}
	rows, err := q.UpdateRunInteractionPolicy(ctx, sqlcgen.UpdateRunInteractionPolicyParams{
		InteractionPolicyProto: rawPolicy,
		UpdatedAt:              now,
		RunID:                  res.GetRunId(),
		StreamID:               streamID,
	})
	if err != nil {
		return err
	}
	if rows == 0 {
		return spi.ErrRunNotFound
	}
	return tx.Commit()
}
