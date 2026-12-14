package core

import (
	"context"
	"errors"
	"strings"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

// SetReasoningEffort uses the same per-run gate and persisted command receipt
// as delivery and compaction. A readback mismatch is never an accepted change.
func (k *Kernel) SetReasoningEffort(ctx context.Context, runID, commandID, level string) (*pb.CommandResult, error) {
	if level == "" || strings.TrimSpace(level) != level || len(level) > 64 || strings.TrimSpace(runID) == "" || strings.TrimSpace(commandID) == "" {
		return nil, ErrInvalidSessionRequest
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	result, err := k.execute(ctx, runID, commandID, false, func(ctx context.Context, ar *activeRun) (*pb.CommandResult, error) {
		s, ok := ar.session.(spi.EffortSession)
		if !ok {
			return &pb.CommandResult{DeliveryStatus: pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED, Failure: &pb.FailureDetail{Code: pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, Message: "runtime does not support live reasoning effort"}}, nil
		}
		got, err := s.SetReasoningEffort(ctx, level)
		if err == nil && got.GetAccepted() && got.GetEffectiveReasoningEffort() != level {
			return &pb.CommandResult{DeliveryStatus: pb.DeliveryStatus_DELIVERY_STATUS_FAILED, Failure: &pb.FailureDetail{Code: pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, Message: "reasoning effort was not confirmed"}}, nil
		}
		return got, err
	})
	if err == nil && result.GetAccepted() && result.GetEffectiveReasoningEffort() != level {
		return nil, errors.New("command_id was already used for a different operation or level")
	}
	return result, err
}
