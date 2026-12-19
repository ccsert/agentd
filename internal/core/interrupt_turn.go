package core

import (
	"context"
	"strings"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

// InterruptTurn rechecks the caller's cursor inside the command gate. The
// driver has the final say: it may already be starting the next queued turn
// while the stream pump is still persisting the previous one.
func (k *Kernel) InterruptTurn(ctx context.Context, runID, commandID, streamID string, after uint64) (*pb.CommandResult, error) {
	if strings.TrimSpace(runID) == "" || strings.TrimSpace(commandID) == "" || strings.TrimSpace(streamID) == "" || after == 0 {
		return nil, ErrInvalidSessionRequest
	}
	return k.execute(ctx, runID, commandID, false, func(ctx context.Context, ar *activeRun) (*pb.CommandResult, error) {
		if ar.origin != originLocal || ar.streamID != streamID {
			return interruptRejected(pb.DeliveryStatus_DELIVERY_STATUS_FAILED, pb.FailureCode_FAILURE_CODE_POLICY_REJECTED, "not the active local stream")
		}
		head, _, err := k.store.GetStreamCursor(ctx, streamID)
		if err != nil {
			return nil, err
		}
		ar.stopMu.Lock()
		active := ar.turn == turnGenerating && ar.turnStartSeq > 0 && after >= ar.turnStartSeq && after <= head
		id, queued := ar.turnID, ar.pendingTurns > 0
		ar.stopMu.Unlock()
		if !active {
			return interruptRejected(pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_NO_ACTIVE_TURN, pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, "turn is no longer active")
		}
		if ar.watchdog.waitingPhase() != pb.SessionPhase_SESSION_PHASE_UNSPECIFIED {
			return interruptRejected(pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_BUSY, pb.FailureCode_FAILURE_CODE_POLICY_REJECTED, "session has a pending interaction")
		}
		driver, targeted := ar.session.(spi.TurnInterruptSession)
		if (targeted && id == "") || (!targeted && queued) {
			return interruptRejected(pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED, pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, "cannot isolate the requested turn")
		}
		return sessionCommand(func(ctx context.Context, ar *activeRun) error {
			if targeted {
				return driver.InterruptTurn(ctx, id)
			}
			// No later input is queued or can enter the gate until we return.
			return ar.session.Abort(ctx, "interrupt current turn")
		})(ctx, ar)
	})
}

func interruptRejected(status pb.DeliveryStatus, code pb.FailureCode, message string) (*pb.CommandResult, error) {
	return &pb.CommandResult{DeliveryStatus: status, Failure: &pb.FailureDetail{Code: code, Message: message}}, nil
}
