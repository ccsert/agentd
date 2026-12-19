package acp

import (
	"context"
	"errors"
	"fmt"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	acpsdk "github.com/coder/acp-go-sdk"
)

type legacyModelState struct {
	Current string `json:"currentModelId"`
}

func selectSessionModel(ctx context.Context, conn sessionConn, setup sessionSetup, model, openCodeModel string) ([]acpsdk.SessionConfigOption, error) {
	if openCodeModel != "" {
		model = openCodeModel
	}
	options := setup.options
	if model == "" {
		return options, nil
	}
	selector := modelSelector(options)
	if selector != nil && string(selector.CurrentValue) == model {
		return options, nil
	}
	if selector == nil && openCodeModel == "" {
		if setup.models == nil {
			return nil, unsupportedSelection("The ACP session setup did not advertise model selection")
		}
		return options, selectLegacyModel(ctx, conn, setup, model)
	}
	configID := acpsdk.SessionConfigId("model")
	if selector != nil {
		configID = selector.Id
	}
	returned, err := setSessionConfigModel(ctx, conn, setup.id, configID, model)
	if rpcErrorCode(err, -32601) && openCodeModel != "" {
		// Older OpenCode versions use the model in the injected config.
		return options, nil
	}
	if err != nil {
		action := "apply model selection"
		if openCodeModel != "" {
			action = "select OpenCode provider model"
		}
		return nil, optionSelectionError(action, acpsdk.AgentMethodSessionSetConfigOption, err)
	}
	for _, option := range returned {
		if choice := option.Select; choice != nil && choice.Id == configID {
			applied := string(choice.CurrentValue)
			if applied == model || compositeModelApplied(applied, model, returned) {
				return returned, nil
			}
			return nil, unsupportedSelection("ACP agent did not apply the requested model")
		}
	}
	// Older OpenCode can apply the injected model without returning a selector.
	if openCodeModel != "" {
		return returned, nil
	}
	return nil, unsupportedSelection("ACP agent did not confirm the requested model")
}

func setSessionConfigModel(ctx context.Context, conn sessionConn, sessionID acpsdk.SessionId, configID acpsdk.SessionConfigId, model string) ([]acpsdk.SessionConfigOption, error) {
	result, err := conn.SetSessionConfigOption(ctx, acpsdk.SetSessionConfigOptionRequest{
		ValueId: &acpsdk.SetSessionConfigOptionValueId{
			ConfigId: configID, SessionId: sessionID, Value: acpsdk.SessionConfigValueId(model),
		},
	})
	if err != nil {
		return nil, err
	}
	return result.ConfigOptions, nil
}

func selectLegacyModel(ctx context.Context, conn sessionConn, setup sessionSetup, model string) error {
	if setup.models.Current == model {
		return nil
	}
	return setLegacyModel(ctx, conn, setup.id, model)
}

func setLegacyModel(ctx context.Context, conn sessionConn, sessionID acpsdk.SessionId, model string) error {
	params := struct {
		SessionID acpsdk.SessionId `json:"sessionId"`
		ModelID   string           `json:"modelId"`
	}{SessionID: sessionID, ModelID: model}
	// This legacy method confirms the requested model by success, with no state in the response.
	_, err := callSession[struct{}](ctx, conn, "session/set_model", params)
	if err != nil {
		return optionSelectionError("select model", "session/set_model", err)
	}
	return nil
}

func modelSelector(options []acpsdk.SessionConfigOption) *acpsdk.SessionConfigOptionSelect {
	for _, option := range options {
		choice := option.Select
		if choice != nil && (choice.Id == "model" || choice.Category != nil && *choice.Category == acpsdk.SessionConfigOptionCategoryModel) {
			return choice
		}
	}
	return nil
}

func compositeModelApplied(applied, requested string, options []acpsdk.SessionConfigOption) bool {
	// Some ACP peers normalize a model variant into separate model and thought-level selectors.
	effort := effortSelector(options)
	return applied != "" && effort != nil && effort.CurrentValue != "" && applied+"-"+string(effort.CurrentValue) == requested
}

func effortSelector(options []acpsdk.SessionConfigOption) *acpsdk.SessionConfigOptionSelect {
	for _, option := range options {
		choice := option.Select
		if choice != nil && (choice.Id == "reasoning_effort" || choice.Id == "thought_level" ||
			choice.Category != nil && *choice.Category == acpsdk.SessionConfigOptionCategoryThoughtLevel) {
			return choice
		}
	}
	return nil
}

func selectSessionEffort(ctx context.Context, conn sessionConn, sessionID acpsdk.SessionId, effort string, options []acpsdk.SessionConfigOption) ([]acpsdk.SessionConfigOption, error) {
	choice := effortSelector(options)
	if choice == nil {
		return nil, unsupportedSelection("The ACP session setup did not advertise reasoning_effort")
	}
	value := acpsdk.SessionConfigValueId(effort)
	if choice.CurrentValue == value {
		return options, nil
	}
	returned, err := setSessionConfigEffort(ctx, conn, sessionID, choice.Id, value)
	if err != nil {
		return nil, optionSelectionError("set reasoning effort", acpsdk.AgentMethodSessionSetConfigOption, err)
	}
	for _, option := range returned {
		if option.Select != nil && option.Select.Id == choice.Id && option.Select.CurrentValue == value {
			return returned, nil
		}
	}
	return nil, unsupportedSelection("ACP agent did not apply the requested reasoning effort")
}

func setSessionConfigEffort(ctx context.Context, conn sessionConn, sessionID acpsdk.SessionId, configID acpsdk.SessionConfigId, value acpsdk.SessionConfigValueId) ([]acpsdk.SessionConfigOption, error) {
	result, err := conn.SetSessionConfigOption(ctx, acpsdk.SetSessionConfigOptionRequest{
		ValueId: &acpsdk.SetSessionConfigOptionValueId{ConfigId: configID, SessionId: sessionID, Value: value},
	})
	if err != nil {
		return nil, err
	}
	return result.ConfigOptions, nil
}

func optionSelectionError(option, method string, err error) error {
	if rpcErrorCode(err, -32601) {
		return missingSessionMethod(method)
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || rpcErrorCode(err, -32000) {
		return sessionStartupError(option, err)
	}
	return fmt.Errorf("%w: %w", unsupportedSelection("ACP could not "+option), safeRPCError(err))
}

func unsupportedSelection(reason string) error {
	return &spi.StartupError{Code: pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, Message: reason}
}
