package core

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

var ErrWorkspaceMaintenance = errors.New("workspace maintenance is in progress")

func (k *Kernel) RunGC(ctx context.Context, req *pb.RunGCRequest) (*pb.RunGCResponse, error) {
	seconds := req.GetOlderThanSeconds()
	if seconds <= 0 || seconds > math.MaxInt64/int64(time.Second) {
		return nil, fmt.Errorf("%w: older_than_seconds must be a positive duration", ErrInvalidSessionRequest)
	}
	k.admission.Lock()
	if k.stopping || k.pruning || len(k.startups) > 0 {
		k.admission.Unlock()
		return nil, ErrWorkspaceMaintenance
	}
	k.pruning = true
	k.wg.Add(1)
	k.admission.Unlock()
	defer func() {
		k.admission.Lock()
		k.pruning = false
		k.admission.Unlock()
		k.wg.Done()
	}()
	k.changes.mergeMu.Lock()
	defer k.changes.mergeMu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	age := time.Duration(seconds) * time.Second
	cutoff := time.Now().Add(-age)
	const limit = 1000
	result := &pb.RunGCResponse{}
	if err := k.pruneStorage(ctx, req, age, result); err != nil {
		return nil, err
	}
	runs, records, err := k.store.PruneExpiredTerminalRuns(ctx, cutoff, req.GetDryRun(), limit)
	if err != nil {
		return nil, err
	}
	result.DeletedRuns, result.DeletedRecords = runs, records
	if runs == limit {
		result.Warnings = append(result.Warnings, "run GC reached the batch limit")
	}
	return result, nil
}
