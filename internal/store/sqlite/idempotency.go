package sqlite

import (
	"context"
	"database/sql"
	"errors"

	"agentd.dev/agentd/internal/store/sqlite/sqlcgen"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
)

func (s *Store) ReserveRunCreation(ctx context.Context, key, fingerprint, runID string) (bool, error) {
	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	q := s.writeQueries.WithTx(tx)
	if err := q.ReserveRunCreationKey(ctx, sqlcgen.ReserveRunCreationKeyParams{
		RequestKey: key, RequestFingerprint: fingerprint, RunID: runID,
	}); err != nil {
		return false, err
	}
	prior, err := q.GetRunCreationKey(ctx, key)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if prior.RequestFingerprint != fingerprint || prior.RunID != runID {
		return false, nil
	}
	return true, tx.Commit()
}

func (s *Store) GetWorkspaceMergeReceipt(ctx context.Context, key string) (string, *pb.ApplyWorkspaceMergeResponse, error) {
	row, err := s.readQueries.GetWorkspaceMergeReceipt(ctx, key)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil, nil
	}
	if err != nil {
		return "", nil, err
	}
	result := &pb.ApplyWorkspaceMergeResponse{}
	if err := proto.Unmarshal(row.ResponseProto, result); err != nil {
		return "", nil, err
	}
	return row.RequestFingerprint, result, nil
}

func (s *Store) SaveWorkspaceMergeReceipt(ctx context.Context, key, fingerprint string, response *pb.ApplyWorkspaceMergeResponse) error {
	data, err := proto.Marshal(response)
	if err != nil {
		return err
	}
	return s.writeQueries.SaveWorkspaceMergeReceipt(ctx, sqlcgen.SaveWorkspaceMergeReceiptParams{
		RequestKey: key, RequestFingerprint: fingerprint, ResponseProto: data,
	})
}
