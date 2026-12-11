package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"agentd.dev/agentd/internal/store/sqlite/sqlcgen"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

// SaveMachineBinding commits the machine identity and its initial bundle together.
func (s *Store) SaveMachineBinding(ctx context.Context, profile, machineID, endpoint string, bundle *agentdv1.CapabilityBundle) error {
	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	q := s.writeQueries.WithTx(tx)
	if err := upsertMachineState(ctx, q, profile, machineID, endpoint); err != nil {
		return fmt.Errorf("persist machine state: %w", err)
	}
	if bundle != nil {
		if err := upsertCapabilityBundle(ctx, q, profile, bundle); err != nil {
			return fmt.Errorf("cache initial capability bundle: %w", err)
		}
	}
	return tx.Commit()
}

func (s *Store) UpsertMachineState(ctx context.Context, profile, machineID, endpoint string) error {
	return upsertMachineState(ctx, s.writeQueries, profile, machineID, endpoint)
}

func upsertMachineState(ctx context.Context, q *sqlcgen.Queries, profile, machineID, endpoint string) error {
	now := time.Now().UTC().Format(time.RFC3339Nano)
	return q.UpsertMachineState(ctx, sqlcgen.UpsertMachineStateParams{
		ProfileName:          profile,
		MachineID:            machineID,
		ControlPlaneEndpoint: endpoint,
		RegisteredAt:         now,
		UpdatedAt:            now,
	})
}

func (s *Store) GetMachineID(ctx context.Context, profile string) (string, bool, error) {
	row, err := s.readQueries.GetMachineState(ctx, profile)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return row.MachineID, true, nil
}
