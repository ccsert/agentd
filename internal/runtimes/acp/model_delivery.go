package acp

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	acpsdk "github.com/coder/acp-go-sdk"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var _ spi.ModelInputSession = (*acpSession)(nil)

const (
	modelSwitchTimeout   = 10 * time.Second
	modelRollbackTimeout = 2 * time.Second
)

func (setup sessionSetup) clone() sessionSetup {
	cloned := sessionSetup{
		id:      setup.id,
		options: slices.Clone(setup.options),
	}
	if setup.models != nil {
		models := *setup.models
		cloned.models = &models
	}
	return cloned
}

func currentModelValue(setup sessionSetup) string {
	if sel := modelSelector(setup.options); sel != nil {
		return string(sel.CurrentValue)
	}
	if setup.models != nil {
		return setup.models.Current
	}
	return ""
}

func currentEffortValue(options []acpsdk.SessionConfigOption) string {
	if sel := effortSelector(options); sel != nil {
		return string(sel.CurrentValue)
	}
	return ""
}

// DeliverModelInput updates the active DSH ACP session's model/effort options,
// verifies the native response, and only then dispatches the WHEN_IDLE prompt.
// Rejections before any native mutation return REJECTED_UNSUPPORTED so callers
// can recover; partial or ambiguous failures after a mutation return FAILED.
func (s *acpSession) DeliverModelInput(ctx context.Context, commandID string, sender *agentdv1.ActorRef, cmd *agentdv1.DeliverInputCommand, opts *agentdv1.TurnModelOptions) (*agentdv1.CommandResult, error) {
	if cmd == nil {
		return nil, errors.New("deliver command is required")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	result := &agentdv1.CommandResult{CommandId: commandID}
	defer func() { result.ProcessedAt = timestamppb.Now() }()

	if cmd.GetMode() != agentdv1.DeliveryMode_DELIVERY_MODE_WHEN_IDLE {
		rejectModelUnsupported(result, "per-turn model options require explicit WHEN_IDLE delivery mode")
		return result, nil
	}
	if strings.TrimSpace(opts.GetServiceTier()) != "" {
		rejectModelUnsupported(result, "DSH ACP does not support per-turn service_tier")
		return result, nil
	}
	input, err := newPromptInput(cmd.GetInputId(), sender, cmd.GetContent(), cmd.GetParts(), s.imageSupported)
	if err != nil {
		rejectModelUnsupported(result, err.Error())
		return result, nil
	}

	reqModel := strings.TrimSpace(opts.GetModel())
	reqEffort := strings.TrimSpace(opts.GetReasoningEffort())

	actionCtx, cancel := context.WithTimeout(ctx, modelSwitchTimeout)
	defer cancel()
	turn, err := s.beginAction(actionCtx)
	if err != nil {
		rejectAction(result, err)
		return result, nil
	}
	defer s.endAction()

	s.mu.Lock()
	closing := s.closing || disconnected(s.conn.Done())
	supported := s.dshModelSwitch
	invalid := s.modelConfigInvalid
	busy := turn != nil || s.active != nil || len(s.queue) != 0
	prevSetup := s.setup.clone()
	if prevSetup.id == "" {
		prevSetup.id = s.nativeID
	}
	s.mu.Unlock()

	switch {
	case closing:
		rejectAction(result, errSessionClosed)
		return result, nil
	case !supported:
		rejectModelUnsupported(result, "ACP driver does not support per-turn model switching")
		return result, nil
	case invalid:
		rejectModelConfigInvalid(result)
		return result, nil
	case busy:
		reject(result, agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_BUSY, agentdv1.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, "ACP turn is active")
		return result, nil
	case prevSetup.id == "":
		rejectModelUnsupported(result, "ACP session setup is unavailable for model switching")
		return result, nil
	}

	prevModelSel := modelSelector(prevSetup.options)
	prevModel := currentModelValue(prevSetup)
	prevEffortSel := effortSelector(prevSetup.options)
	prevEffort := currentEffortValue(prevSetup.options)

	modelNeedsRPC := false
	if reqModel != "" {
		if prevModelSel == nil && prevSetup.models == nil {
			rejectModelUnsupported(result, "The ACP session setup did not advertise model selection")
			return result, nil
		}
		if prevModelSel != nil {
			modelNeedsRPC = string(prevModelSel.CurrentValue) != reqModel
		} else {
			modelNeedsRPC = prevSetup.models.Current != reqModel
		}
	}
	if reqEffort != "" && !modelNeedsRPC && prevEffortSel == nil {
		rejectModelUnsupported(result, "The ACP session setup did not advertise reasoning_effort")
		return result, nil
	}
	if reqEffort != "" && modelNeedsRPC && prevModelSel == nil && prevEffortSel == nil {
		rejectModelUnsupported(result, "The ACP session setup did not advertise reasoning_effort")
		return result, nil
	}

	working := prevSetup.clone()
	var modelSent, effortSent bool
	var rawReturned []acpsdk.SessionConfigOption

	fail := func(cause error, rawErr error, allowUnsupported bool) {
		if allowUnsupported && rpcErrorCode(rawErr, -32601) {
			rejectModelUnsupported(result, cause.Error())
			return
		}
		restored, rbErr := s.recoverModelConfig(actionCtx, prevSetup, prevModel, prevEffort, modelSent, effortSent, rawReturned)
		failure := modelFailure(cause)
		if rbErr != nil {
			failure.Message = fmt.Sprintf("%s (rollback failed: %s; session model state is unverified)", failure.Message, safeRPCError(rbErr).Error())
		} else if !restored {
			failure.Message += " (session model state could not be verified)"
		}
		result.DeliveryStatus = agentdv1.DeliveryStatus_DELIVERY_STATUS_FAILED
		result.Failure = failure
	}

	if modelNeedsRPC {
		modelSent = true
		if prevModelSel != nil {
			returned, rpcErr := setSessionConfigModel(actionCtx, s.conn, working.id, prevModelSel.Id, reqModel)
			if rpcErr != nil {
				fail(optionSelectionError("apply model selection", acpsdk.AgentMethodSessionSetConfigOption, rpcErr), rpcErr, !effortSent)
				return result, nil
			}
			rawReturned = returned
			if !modelOptionApplied(returned, prevModelSel.Id, reqModel) {
				fail(unsupportedSelection("ACP agent did not apply the requested model"), nil, false)
				return result, nil
			}
			working.options = returned
		} else {
			if rpcErr := setLegacyModel(actionCtx, s.conn, working.id, reqModel); rpcErr != nil {
				fail(rpcErr, rpcErr, !effortSent)
				return result, nil
			}
			working.models = &legacyModelState{Current: reqModel}
		}
	}

	if reqEffort != "" {
		rawReturned = nil
		choice := effortSelector(working.options)
		if choice == nil {
			cause := unsupportedSelection("The ACP session setup did not advertise reasoning_effort")
			if !modelSent {
				rejectModelUnsupported(result, cause.Error())
				return result, nil
			}
			fail(cause, nil, false)
			return result, nil
		}
		target := acpsdk.SessionConfigValueId(reqEffort)
		if choice.CurrentValue != target {
			effortSent = true
			returned, rpcErr := setSessionConfigEffort(actionCtx, s.conn, working.id, choice.Id, target)
			if rpcErr != nil {
				fail(optionSelectionError("set reasoning effort", acpsdk.AgentMethodSessionSetConfigOption, rpcErr), rpcErr, !modelSent)
				return result, nil
			}
			rawReturned = returned
			if !effortOptionApplied(returned, choice.Id, target) {
				fail(unsupportedSelection("ACP agent did not apply the requested reasoning effort"), nil, false)
				return result, nil
			}
			working.options = mergeEffortOptions(working.options, returned)
			if modelSent && prevModelSel != nil && !modelOptionApplied(working.options, prevModelSel.Id, reqModel) {
				fail(unsupportedSelection("ACP agent changed model while setting reasoning effort"), nil, false)
				return result, nil
			}
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing || disconnected(s.conn.Done()) {
		if modelSent || effortSent {
			s.modelConfigInvalid = true
		}
		rejectAction(result, errSessionClosed)
		return result, nil
	}
	s.setup = working.clone()
	if reqModel != "" {
		s.modelID = reqModel
	}
	if ef := currentEffortValue(working.options); ef != "" {
		result.EffectiveReasoningEffort = ef
	}
	s.startLocked(input)
	result.Accepted = true
	result.DeliveryStatus = agentdv1.DeliveryStatus_DELIVERY_STATUS_STARTED
	return result, nil
}

func (s *acpSession) recoverModelConfig(
	ctx context.Context,
	prevSetup sessionSetup,
	prevModel, prevEffort string,
	modelSent, effortSent bool,
	rawReturned []acpsdk.SessionConfigOption,
) (bool, error) {
	if alreadyAtPriorConfig(prevSetup, prevModel, prevEffort, modelSent, effortSent, rawReturned) {
		restored := prevSetup.clone()
		if modelSent {
			restored.options = slices.Clone(rawReturned)
		} else {
			restored.options = mergeEffortOptions(prevSetup.options, rawReturned)
		}
		s.mu.Lock()
		s.setup = restored
		s.mu.Unlock()
		return true, nil
	}

	s.mu.Lock()
	closed := s.closing || disconnected(s.conn.Done())
	s.mu.Unlock()
	if closed {
		s.markModelConfigInvalid()
		return false, errSessionClosed
	}

	rbCtx, rbCancel := context.WithTimeout(context.WithoutCancel(ctx), modelRollbackTimeout)
	defer rbCancel()

	restoredOptions, rbErr := s.rollbackNativeConfig(rbCtx, prevSetup, prevModel, prevEffort, modelSent, effortSent)
	if rbErr != nil {
		s.markModelConfigInvalid()
		return false, rbErr
	}

	restored := prevSetup.clone()
	if restoredOptions != nil {
		restored.options = slices.Clone(restoredOptions)
	}
	s.mu.Lock()
	s.setup = restored
	s.mu.Unlock()
	return true, nil
}

func (s *acpSession) rollbackNativeConfig(
	ctx context.Context,
	prevSetup sessionSetup,
	prevModel, prevEffort string,
	modelSent, effortSent bool,
) ([]acpsdk.SessionConfigOption, error) {
	var restored []acpsdk.SessionConfigOption
	prevModelSel := modelSelector(prevSetup.options)
	if modelSent {
		if prevModel == "" {
			return nil, errors.New("previous model is unknown")
		}
		if prevModelSel != nil {
			opts, err := setSessionConfigModel(ctx, s.conn, prevSetup.id, prevModelSel.Id, prevModel)
			if err != nil {
				return nil, err
			}
			if !exactOptionValue(opts, prevModelSel.Id, acpsdk.SessionConfigValueId(prevModel)) {
				return nil, errors.New("previous model was not confirmed")
			}
			restored = opts
		} else if prevSetup.models != nil {
			if prevEffort != "" {
				return nil, errors.New("legacy model rollback cannot verify reasoning effort")
			}
			if err := setLegacyModel(ctx, s.conn, prevSetup.id, prevModel); err != nil {
				return nil, err
			}
			return slices.Clone(prevSetup.options), nil
		} else {
			return nil, errors.New("previous model selector is unavailable")
		}
	}

	if effortSent || modelSent {
		if prevEffort != "" {
			target := acpsdk.SessionConfigValueId(prevEffort)
			var ef *acpsdk.SessionConfigOptionSelect
			base := prevSetup.options
			if restored != nil {
				ef = effortSelector(restored)
				base = restored
			} else {
				ef = effortSelector(prevSetup.options)
			}
			if ef == nil {
				return nil, errors.New("previous reasoning effort selector is missing")
			}
			if restored == nil || ef.CurrentValue != target {
				opts, err := setSessionConfigEffort(ctx, s.conn, prevSetup.id, ef.Id, target)
				if err != nil {
					return nil, err
				}
				if !effortOptionApplied(opts, ef.Id, target) {
					return nil, errors.New("previous reasoning effort was not confirmed")
				}
				restored = mergeEffortOptions(base, opts)
				if modelSent && prevModelSel != nil && !exactOptionValue(restored, prevModelSel.Id, acpsdk.SessionConfigValueId(prevModel)) {
					return nil, errors.New("previous model changed during reasoning effort rollback")
				}
			}
		} else if effortSent {
			return nil, errors.New("previous reasoning effort is unknown")
		}
	}
	return restored, nil
}

func (s *acpSession) markModelConfigInvalid() {
	s.mu.Lock()
	s.modelConfigInvalid = true
	s.mu.Unlock()
}

func alreadyAtPriorConfig(
	prevSetup sessionSetup,
	prevModel, prevEffort string,
	modelSent, effortSent bool,
	rawReturned []acpsdk.SessionConfigOption,
) bool {
	if len(rawReturned) == 0 {
		return false
	}
	if modelSent {
		if effortSent && prevEffort == "" {
			return false
		}
		sel := modelSelector(prevSetup.options)
		if sel == nil || prevModel == "" || !exactOptionValue(rawReturned, sel.Id, acpsdk.SessionConfigValueId(prevModel)) {
			return false
		}
		if prevEffort != "" {
			ef := effortSelector(rawReturned)
			return ef != nil && string(ef.CurrentValue) == prevEffort
		}
		return true
	}
	if effortSent {
		ef := effortSelector(prevSetup.options)
		return ef != nil && prevEffort != "" && effortOptionApplied(rawReturned, ef.Id, acpsdk.SessionConfigValueId(prevEffort))
	}
	return false
}

func modelOptionApplied(options []acpsdk.SessionConfigOption, configID acpsdk.SessionConfigId, model string) bool {
	for _, option := range options {
		if choice := option.Select; choice != nil && choice.Id == configID {
			applied := string(choice.CurrentValue)
			return applied == model || compositeModelApplied(applied, model, options)
		}
	}
	return false
}

func exactOptionValue(options []acpsdk.SessionConfigOption, configID acpsdk.SessionConfigId, value acpsdk.SessionConfigValueId) bool {
	for _, option := range options {
		if choice := option.Select; choice != nil && choice.Id == configID {
			return choice.CurrentValue == value
		}
	}
	return false
}

func effortOptionApplied(options []acpsdk.SessionConfigOption, configID acpsdk.SessionConfigId, value acpsdk.SessionConfigValueId) bool {
	return exactOptionValue(options, configID, value)
}

func mergeEffortOptions(current, returned []acpsdk.SessionConfigOption) []acpsdk.SessionConfigOption {
	if modelSelector(returned) != nil {
		return slices.Clone(returned)
	}
	merged := slices.Clone(current)
	for _, option := range returned {
		if option.Select == nil {
			continue
		}
		replaced := false
		for i, existing := range merged {
			if existing.Select != nil && existing.Select.Id == option.Select.Id {
				merged[i] = option
				replaced = true
				break
			}
		}
		if !replaced {
			merged = append(merged, option)
		}
	}
	return merged
}

func rejectModelUnsupported(result *agentdv1.CommandResult, message string) {
	reject(result, agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED, agentdv1.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, message)
}

func rejectModelConfigInvalid(result *agentdv1.CommandResult) {
	reject(result, agentdv1.DeliveryStatus_DELIVERY_STATUS_FAILED, agentdv1.FailureCode_FAILURE_CODE_INTERNAL,
		"ACP session model configuration is unverified after a failed update; start a new session")
}

func modelFailure(err error) *agentdv1.FailureDetail {
	var startup *spi.StartupError
	if errors.As(err, &startup) && startup.Code != agentdv1.FailureCode_FAILURE_CODE_UNSPECIFIED {
		return &agentdv1.FailureDetail{Code: startup.Code, Message: err.Error()}
	}
	code := agentdv1.FailureCode_FAILURE_CODE_INTERNAL
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		code = agentdv1.FailureCode_FAILURE_CODE_TIMEOUT
	case errors.Is(err, context.Canceled), errors.Is(err, errSessionClosed):
		code = agentdv1.FailureCode_FAILURE_CODE_CANCELLED
	}
	return &agentdv1.FailureDetail{Code: code, Message: err.Error()}
}
