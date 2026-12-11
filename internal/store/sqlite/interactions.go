package sqlite

import (
	"context"
	"database/sql"
	"errors"

	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/store/sqlite/sqlcgen"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
)

func projectInteraction(ctx context.Context, q *sqlcgen.Queries, env *pb.RecordEnvelope, now string) error {
	event := env.GetControlEvent()
	request := event.GetInteraction()
	id := request.GetRequestId()
	if id == "" {
		return nil
	}
	state := sqlcgen.RefreshRunInteractionStateParams{RunID: env.GetRunId(), StreamID: env.GetStreamId(), UpdatedAt: now}
	switch event.GetKind() {
	case pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED:
		summary, err := proto.Marshal(&pb.InteractionRequest{
			RequestId: id, Kind: request.GetKind(), ExpiresAt: request.GetExpiresAt(),
			TimeoutSeconds: request.GetTimeoutSeconds(), TimeoutAction: request.GetTimeoutAction(),
		})
		if err != nil {
			return err
		}
		if err := q.AddPendingRunInteraction(ctx, sqlcgen.AddPendingRunInteractionParams{
			RunID: state.RunID, StreamID: state.StreamID, Seq: int64(env.GetSeq()), RequestID: id, SummaryProto: summary,
		}); err != nil {
			return err
		}
		state.PreviousState, state.NextState, state.HasPending = "running", "waiting_interaction", 1
	case pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_RESOLVED:
		deleted, err := q.ResolvePendingRunInteraction(ctx, sqlcgen.ResolvePendingRunInteractionParams{
			RunID: state.RunID, StreamID: state.StreamID, RequestID: id,
		})
		if err != nil || deleted == 0 {
			return err
		}
		state.PreviousState, state.NextState = "waiting_interaction", "running"
	default:
		return nil
	}
	changed, err := q.RefreshRunInteractionState(ctx, state)
	if err != nil || changed == 0 {
		return err
	}
	return q.BumpRunHybridSyncRevision(ctx, sqlcgen.BumpRunHybridSyncRevisionParams{UpdatedAt: now, RunID: state.RunID})
}

func (s *Store) InspectRun(ctx context.Context, runID string) (spi.RunInspection, error) {
	tx, err := s.readDB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return spi.RunInspection{}, err
	}
	defer tx.Rollback()
	q := s.readQueries.WithTx(tx)
	row, err := q.GetRun(ctx, runID)
	if errors.Is(err, sql.ErrNoRows) {
		return spi.RunInspection{}, spi.ErrRunNotFound
	}
	if err != nil {
		return spi.RunInspection{}, err
	}
	result := spi.RunInspection{RunRecord: toRunRecord(row)}
	if row.InteractionPolicyProto != nil {
		result.InteractionPolicy = &pb.RunInteractionPolicy{}
		if err := proto.Unmarshal(row.InteractionPolicyProto, result.InteractionPolicy); err != nil {
			return spi.RunInspection{}, err
		}
	}
	if result.State != pb.RunState_RUN_STATE_WAITING_INTERACTION {
		return result, nil
	}
	const limit = 128
	rows, err := q.ListPendingRunInteractions(ctx, sqlcgen.ListPendingRunInteractionsParams{
		RunID: runID, StreamID: result.StreamID, RowLimit: limit + 1,
	})
	if err != nil {
		return spi.RunInspection{}, err
	}
	result.PendingInteractionsTruncated = len(rows) > limit
	for _, row := range rows[:min(len(rows), limit)] {
		summary := &pb.InteractionRequest{}
		if err := proto.Unmarshal(row, summary); err != nil {
			return spi.RunInspection{}, err
		}
		result.PendingInteractions = append(result.PendingInteractions, summary)
	}
	return result, nil
}
