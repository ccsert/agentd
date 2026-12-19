package core

import (
	"context"
	"errors"
	"slices"
	"strings"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
)

const (
	maxTurnModelLength  = 256
	maxTurnEffortLength = 64
	redactedModelError  = "turn model contains redacted or sensitive content"
)

var errTurnModelStoreUnsupported = errors.New("store does not support turn model persistence")

// DeliverModelInput delivers a WHEN_IDLE input with an explicit turn model
// selection on an idle local session. It reuses executeTracked for the
// per-run command gate, idempotency, redaction, hooks, WAL echo matching, and
// receipt persistence.
func (k *Kernel) DeliverModelInput(ctx context.Context, runID, commandID string, sender *pb.ActorRef, input *pb.DeliverInputCommand, turnModel *pb.TurnModelOptions) (*pb.CommandResult, error) {
	cleanModel, err := validateTurnModelRequest(runID, commandID, input, turnModel)
	if err != nil {
		return nil, err
	}
	tmStore, ok := k.store.(spi.TurnModelCommandStore)
	if !ok {
		return nil, errTurnModelStoreUnsupported
	}
	action := &commandAction{tmStore: tmStore}
	action.invoke = k.deliverModelInput(commandID, sender, input, cleanModel, action)
	return k.executeTracked(ctx, runID, commandID, false, nil, action)
}

func validateTurnModelRequest(runID, commandID string, input *pb.DeliverInputCommand, turnModel *pb.TurnModelOptions) (*pb.TurnModelOptions, error) {
	if strings.TrimSpace(runID) == "" || strings.TrimSpace(commandID) == "" || input == nil || turnModel == nil {
		return nil, ErrInvalidSessionRequest
	}
	if input.GetMode() != pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE {
		return nil, ErrInvalidSessionRequest
	}
	model := turnModel.GetModel()
	if model == "" || strings.TrimSpace(model) != model || len(model) > maxTurnModelLength {
		return nil, ErrInvalidSessionRequest
	}
	effort := turnModel.GetReasoningEffort()
	if strings.TrimSpace(effort) != effort || len(effort) > maxTurnEffortLength {
		return nil, ErrInvalidSessionRequest
	}
	tier := turnModel.GetServiceTier()
	if tier != "" && tier != "priority" {
		return nil, ErrInvalidSessionRequest
	}
	return &pb.TurnModelOptions{
		Model:           model,
		ReasoningEffort: effort,
		ServiceTier:     tier,
	}, nil
}

func (k *Kernel) deliverModelInput(commandID string, sender *pb.ActorRef, input *pb.DeliverInputCommand, turnModel *pb.TurnModelOptions, action *commandAction) runCommand {
	return func(ctx context.Context, ar *activeRun) (*pb.CommandResult, error) {
		if ar.origin != originLocal {
			return rejectModelInput(pb.DeliveryStatus_DELIVERY_STATUS_FAILED, pb.FailureCode_FAILURE_CODE_POLICY_REJECTED, "model switch input is only allowed for local runs"), nil
		}
		if ar.warm != nil || ar.closeAfterTurn {
			return rejectModelInput(pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED, pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, "model switch input is not allowed on warm-reusable sessions"), nil
		}
		if ar.hasModelProvider {
			return rejectModelInput(pb.DeliveryStatus_DELIVERY_STATUS_FAILED, pb.FailureCode_FAILURE_CODE_POLICY_REJECTED, "model switch input is not allowed when a model provider is bound to the session"), nil
		}
		_, bundle := k.hybridSnapshot()
		if platformModelProvider(bundle, ar.runtimeID).GetLocked() {
			return rejectModelInput(pb.DeliveryStatus_DELIVERY_STATUS_FAILED, pb.FailureCode_FAILURE_CODE_POLICY_REJECTED, lockedModelProvider), nil
		}
		if allowed := bundle.GetPolicy().GetAllowedModels(); len(allowed) > 0 && !slices.Contains(allowed, turnModel.GetModel()) {
			return rejectModelInput(pb.DeliveryStatus_DELIVERY_STATUS_FAILED, pb.FailureCode_FAILURE_CODE_POLICY_REJECTED, "model is disallowed by policy"), nil
		}
		if ar.redactor.scrubTurnModel(proto.CloneOf(turnModel)) {
			return rejectModelInput(pb.DeliveryStatus_DELIVERY_STATUS_FAILED, pb.FailureCode_FAILURE_CODE_POLICY_REJECTED, redactedModelError), nil
		}
		if ar.watchdog.waitingPhase() != pb.SessionPhase_SESSION_PHASE_UNSPECIFIED {
			return rejectModelInput(pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_BUSY, pb.FailureCode_FAILURE_CODE_INTERNAL, "session has pending interaction"), nil
		}
		session, ok := ar.session.(spi.ModelInputSession)
		if !ok {
			return rejectModelInput(pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED, pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, "runtime does not support turn model switching"), nil
		}
		if turnModel.GetServiceTier() != "" {
			drv, exists := k.runtimes.Get(ar.runtimeID)
			if !exists {
				return rejectModelInput(pb.DeliveryStatus_DELIVERY_STATUS_FAILED, pb.FailureCode_FAILURE_CODE_INTERNAL, "runtime is not registered"), nil
			}
			desc, err := drv.Probe(ctx, pb.ProbeLevel_PROBE_LEVEL_LOCAL)
			if err != nil || ctx.Err() != nil || desc == nil || !desc.GetInstalled() || desc.GetProbeError() != "" || desc.GetCapabilities() == nil {
				return rejectModelInput(pb.DeliveryStatus_DELIVERY_STATUS_FAILED, pb.FailureCode_FAILURE_CODE_INTERNAL, "failed to probe runtime service tier capability"), nil
			}
			if !desc.GetCapabilities().GetSupportsPriority() {
				return rejectModelInput(pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED, pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, "runtime does not support priority service"), nil
			}
			if ar.watchdog.waitingPhase() != pb.SessionPhase_SESSION_PHASE_UNSPECIFIED {
				return rejectModelInput(pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_BUSY, pb.FailureCode_FAILURE_CODE_INTERNAL, "session has pending interaction"), nil
			}
		}

		ar.stopMu.Lock()
		select {
		case <-ar.stop:
			ar.stopMu.Unlock()
			return inactiveCommand()
		default:
		}
		if ar.turn == turnOpening || ar.turn == turnGenerating || ar.pendingTurns > 0 || ar.delivering {
			ar.stopMu.Unlock()
			return rejectModelInput(pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_BUSY, pb.FailureCode_FAILURE_CODE_INTERNAL, "session is not idle"), nil
		}
		ar.delivering = true
		ar.pendingTurns++
		ar.stopMu.Unlock()

		cleanModel := proto.CloneOf(turnModel)
		res, err := k.executeReservedDelivery(ctx, ar, commandID, sender, input, cleanModel, func(ctx context.Context, mutated *pb.DeliverInputCommand) (*pb.CommandResult, error) {
			if mutated.GetMode() != pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE {
				return rejectModelInput(pb.DeliveryStatus_DELIVERY_STATUS_FAILED, pb.FailureCode_FAILURE_CODE_HOOK_REJECTED, "hook changed delivery mode from WHEN_IDLE"), nil
			}
			if ar.redactor.scrubTurnModel(proto.CloneOf(cleanModel)) {
				return rejectModelInput(pb.DeliveryStatus_DELIVERY_STATUS_FAILED, pb.FailureCode_FAILURE_CODE_POLICY_REJECTED, redactedModelError), nil
			}
			got, sendErr := session.DeliverModelInput(ctx, commandID, sender, mutated, proto.CloneOf(cleanModel))
			if sendErr == nil && got.GetAccepted() && got.GetDeliveryStatus() == pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED {
				return rejectModelInput(pb.DeliveryStatus_DELIVERY_STATUS_FAILED, pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, "runtime reported accepted with unsupported status"), nil
			}
			return got, sendErr
		})
		if err == nil && res.GetAccepted() && res.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED {
			action.streamID = ar.streamID
			action.turnModel = proto.CloneOf(cleanModel)
		}
		return res, err
	}
}

func rejectModelInput(status pb.DeliveryStatus, code pb.FailureCode, message string) *pb.CommandResult {
	return &pb.CommandResult{
		DeliveryStatus: status,
		Failure: &pb.FailureDetail{
			Code:    code,
			Message: message,
		},
	}
}

func (r *Redactor) scrubTurnModel(tm *pb.TurnModelOptions) bool {
	if tm == nil {
		return false
	}
	changed := r.scrubText(&tm.Model)
	changed = r.scrubText(&tm.ReasoningEffort) || changed
	return r.scrubText(&tm.ServiceTier) || changed
}
