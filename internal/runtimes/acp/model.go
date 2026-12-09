package acp

import (
	"context"
	"fmt"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	acpsdk "github.com/coder/acp-go-sdk"
)

func selectSessionModel(ctx context.Context, conn *acpsdk.ClientSideConnection, sessionID acpsdk.SessionId, model, openCodeModel string, options []acpsdk.SessionConfigOption) ([]acpsdk.SessionConfigOption, error) {
	if openCodeModel != "" {
		model = openCodeModel
	}
	if model == "" {
		return options, nil
	}
	var configID acpsdk.SessionConfigId
	for _, option := range options {
		choice := option.Select
		if choice != nil && (choice.Id == "model" || choice.Category != nil && *choice.Category == acpsdk.SessionConfigOptionCategoryModel) {
			if choice.CurrentValue == acpsdk.SessionConfigValueId(model) {
				return options, nil
			}
			configID = choice.Id
			break
		}
	}
	if configID == "" {
		if openCodeModel == "" {
			return nil, unsupportedSessionMethod("model selection")
		}
		configID = "model"
	}
	result, err := conn.SetSessionConfigOption(ctx, acpsdk.SetSessionConfigOptionRequest{
		ValueId: &acpsdk.SetSessionConfigOptionValueId{
			ConfigId: configID, SessionId: sessionID, Value: acpsdk.SessionConfigValueId(model),
		},
	})
	if rpcErrorCode(err, -32601) && openCodeModel != "" {
		// Older OpenCode versions use the model in the injected config.
		return options, nil
	}
	if err != nil {
		if openCodeModel != "" {
			return nil, fmt.Errorf("%s: select OpenCode provider model: %w", pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, safeRPCError(err))
		}
		return nil, fmt.Errorf("%s: ACP agent rejected model selection: %w", pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, safeRPCError(err))
	}
	for _, option := range result.ConfigOptions {
		if choice := option.Select; choice != nil && choice.Id == configID && choice.CurrentValue != acpsdk.SessionConfigValueId(model) {
			return nil, fmt.Errorf("%s: ACP agent did not apply the requested model", pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION)
		}
	}
	return result.ConfigOptions, nil
}

func selectSessionEffort(ctx context.Context, conn *acpsdk.ClientSideConnection, sessionID acpsdk.SessionId, effort string, options []acpsdk.SessionConfigOption) error {
	for _, option := range options {
		choice := option.Select
		if choice == nil || (choice.Id != "reasoning_effort" &&
			(choice.Category == nil || *choice.Category != acpsdk.SessionConfigOptionCategoryThoughtLevel)) {
			continue
		}
		value := acpsdk.SessionConfigValueId(effort)
		if choice.CurrentValue == value {
			return nil
		}
		result, err := conn.SetSessionConfigOption(ctx, acpsdk.SetSessionConfigOptionRequest{
			ValueId: &acpsdk.SetSessionConfigOptionValueId{ConfigId: choice.Id, SessionId: sessionID, Value: value},
		})
		if err != nil {
			return fmt.Errorf("%s: ACP agent rejected reasoning effort: %w", pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, safeRPCError(err))
		}
		for _, updated := range result.ConfigOptions {
			if updated.Select != nil && updated.Select.Id == choice.Id && updated.Select.CurrentValue == value {
				return nil
			}
		}
		return fmt.Errorf("%s: ACP agent did not apply the requested reasoning effort", pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION)
	}
	return unsupportedSessionMethod("reasoning effort")
}
