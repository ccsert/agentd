package sqlite

import (
	"context"
	"fmt"
	"time"

	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/store/sqlite/sqlcgen"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
)

var _ spi.RecordBatchAppender = (*Store)(nil)

func (s *Store) AppendRecord(ctx context.Context, env *agentdv1.RecordEnvelope) error {
	return s.AppendRecords(ctx, []*agentdv1.RecordEnvelope{env})
}

func (s *Store) AppendRecords(ctx context.Context, records []*agentdv1.RecordEnvelope) error {
	if len(records) == 0 {
		return nil
	}
	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	q := s.writeQueries.WithTx(tx)
	if err := appendRecords(ctx, q, records); err != nil {
		return err
	}
	return tx.Commit()
}

func appendRecord(ctx context.Context, q *sqlcgen.Queries, env *agentdv1.RecordEnvelope) error {
	return appendRecords(ctx, q, []*agentdv1.RecordEnvelope{env})
}

func appendRecords(ctx context.Context, q *sqlcgen.Queries, records []*agentdv1.RecordEnvelope) error {
	latest := make(map[string]sqlcgen.AdvanceStreamLatestSeqParams)
	for _, env := range records {
		now := time.Now().UTC().Format(time.RFC3339Nano)
		inserted, err := insertRecord(ctx, q, env, now)
		if err != nil {
			return err
		}
		if !inserted {
			continue
		}
		if err := projectInteraction(ctx, q, env, now); err != nil {
			return err
		}
		streamID, seq := env.GetStreamId(), int64(env.GetSeq())
		if prior, ok := latest[streamID]; ok {
			seq = max(seq, prior.LatestSeq)
		}
		latest[streamID] = sqlcgen.AdvanceStreamLatestSeqParams{
			LatestSeq: seq, LatestSeq_2: seq, UpdatedAt: now, StreamID: streamID,
		}
	}
	for _, params := range latest {
		if err := q.AdvanceStreamLatestSeq(ctx, params); err != nil {
			return err
		}
	}
	return nil
}

func insertRecord(ctx context.Context, q *sqlcgen.Queries, env *agentdv1.RecordEnvelope, now string) (bool, error) {
	raw, err := proto.Marshal(env)
	if err != nil {
		return false, fmt.Errorf("marshal RecordEnvelope: %w", err)
	}
	observed := now
	if env.GetObservedAt() != nil {
		observed = env.GetObservedAt().AsTime().UTC().Format(time.RFC3339Nano)
	}
	redacted := int64(0)
	if env.GetRedacted() {
		redacted = 1
	}
	inserted, err := q.AppendEventWAL(ctx, sqlcgen.AppendEventWALParams{
		StreamID: env.GetStreamId(), Seq: int64(env.GetSeq()),
		RunID: env.GetRunId(), SessionID: env.GetSessionId(),
		ObservedAt: observed, Redacted: redacted, PayloadProto: raw,
	})
	return inserted != 0, err
}
