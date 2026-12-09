package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"agentd.dev/agentd/internal/store/sqlite/sqlcgen"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
)

func (s *Store) UpsertCapabilityBundle(ctx context.Context, profile string, bundle *agentdv1.CapabilityBundle) error {
	return upsertCapabilityBundle(ctx, s.queries, profile, bundle)
}

func upsertCapabilityBundle(ctx context.Context, q *sqlcgen.Queries, profile string, bundle *agentdv1.CapabilityBundle) error {
	if bundle == nil {
		return errors.New("capability bundle is nil")
	}
	raw, err := proto.MarshalOptions{}.MarshalAppend([]byte{}, bundle)
	if err != nil {
		return fmt.Errorf("marshal capability bundle: %w", err)
	}
	return q.UpsertCapabilityBundle(ctx, sqlcgen.UpsertCapabilityBundleParams{
		ProfileName:   profile,
		BundleVersion: bundle.GetBundleVersion(),
		PayloadProto:  raw,
		UpdatedAt:     time.Now().UTC().Format(time.RFC3339Nano),
	})
}

func (s *Store) GetCapabilityBundle(ctx context.Context, profile string) (*agentdv1.CapabilityBundle, bool, error) {
	row, err := s.queries.GetCapabilityBundle(ctx, profile)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	bundle := &agentdv1.CapabilityBundle{}
	if err := proto.Unmarshal(row.PayloadProto, bundle); err != nil {
		return nil, false, fmt.Errorf("unmarshal capability bundle: %w", err)
	}
	return bundle, true, nil
}
