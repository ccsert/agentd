package core

import (
	"context"
	"errors"
	"fmt"

	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// ReconcileInterruptedRuns marks the previous daemon's unfinished runs as unsafe
// to resume. Call it before serving requests or connecting to the control plane.
// Runs owned by this kernel's active sessions are skipped.
func (k *Kernel) ReconcileInterruptedRuns(ctx context.Context) (int, error) {
	const batchSize = 128
	var reconciled int
	runs, err := k.store.ListInterruptedRuns(ctx, batchSize)
	for {
		if err != nil {
			return reconciled, fmt.Errorf("list interrupted runs: %w", err)
		}
		for _, run := range runs {
			if err := ctx.Err(); err != nil {
				return reconciled, err
			}
			if k.activeRun(run.RunID) != nil {
				continue
			}
			event, err := k.reconcileInterruptedRun(ctx, run.RunID)
			if err != nil {
				return reconciled, fmt.Errorf("reconcile interrupted run %q: %w", run.RunID, err)
			}
			if event != nil {
				reconciled++
				if k.bus != nil {
					k.bus.Publish(ctx, *event)
				}
			}
		}
		if len(runs) < batchSize {
			return reconciled, nil
		}
		// Advance past active rows even when they occupy the entire page.
		runs, err = k.store.ListInterruptedRunsAfter(ctx, runs[len(runs)-1], batchSize)
	}
}

func (k *Kernel) reconcileInterruptedRun(ctx context.Context, runID string) (*spi.Event, error) {
	lock := k.runLock(runID)
	lock.Lock()
	defer lock.Unlock()
	if k.activeRun(runID) != nil {
		return nil, nil
	}

	rec, err := k.store.GetRun(ctx, runID)
	if errors.Is(err, spi.ErrRunNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read run: %w", err)
	}
	switch rec.State {
	case agentdv1.RunState_RUN_STATE_CLAIMED, agentdv1.RunState_RUN_STATE_RUNNING, agentdv1.RunState_RUN_STATE_WAITING_INTERACTION:
	default:
		return nil, nil
	}

	if rec.StreamID == "" {
		rec.StreamID = mustUUIDv7()
	}
	seq, _, err := k.store.GetStreamCursor(ctx, rec.StreamID)
	if errors.Is(err, spi.ErrStreamNotFound) {
		if err := k.store.CreateEventStream(ctx, rec.StreamID, "", rec.RunID, rec.SessionID); err != nil {
			return nil, fmt.Errorf("restore event stream: %w", err)
		}
		seq, _, err = k.store.GetStreamCursor(ctx, rec.StreamID)
	}
	if err != nil {
		return nil, fmt.Errorf("read event stream cursor: %w", err)
	}

	report := &agentdv1.CompleteRunRequest{
		TerminalState:       agentdv1.RunState_RUN_STATE_UNKNOWN_RECONCILING,
		CleanupState:        agentdv1.CleanupState_CLEANUP_STATE_UNKNOWN,
		NativeSessionHandle: rec.NativeSessionHandle,
		Failure: &agentdv1.FailureDetail{
			Code:    agentdv1.FailureCode_FAILURE_CODE_RESUME_UNSAFE,
			Message: "daemon process crashed while run was active; external side effects are unknown and require reconciliation",
		},
		CompletedAt: timestamppb.Now(),
	}
	terminal, err := k.persistTerminal(ctx, rec, report, seq, false, nil)
	if err != nil {
		return nil, fmt.Errorf("persist reconciliation terminal: %w", err)
	}
	if rec.Workdir != "" {
		k.updateWorktreeStatus(ctx, rec.RunID, rec.Workdir, artifactRetained)
	}
	return &spi.Event{
		Kind: spi.EventRunCompleted, RunID: rec.RunID, SessionID: rec.SessionID,
		StreamID: rec.StreamID, RuntimeID: rec.RuntimeID, State: report.GetTerminalState(), Seq: terminal.GetSeq(),
	}, nil
}
