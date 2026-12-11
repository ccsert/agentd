package acp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	acpsdk "github.com/coder/acp-go-sdk"
)

func (s *acpSession) CreateElicitation(ctx context.Context, params acpsdk.CreateElicitationRequest) (acpsdk.CreateElicitationResponse, error) {
	req := &agentdv1.InteractionRequest{Kind: "question"}
	var nativeID acpsdk.SessionId
	var meta acpsdk.Meta
	var resolve func(*agentdv1.AnswerInteractionCommand) (interactionReply, error)
	switch {
	case params.Form != nil:
		form := params.Form
		if form.Session != nil {
			nativeID = form.Session.SessionId
		}
		meta = form.Meta
		req.Prompt = form.Message
		resolve = formResolver(req, form.RequestedSchema)
	case params.Url != nil:
		url := params.Url
		if url.Session != nil {
			nativeID = url.Session.SessionId
		}
		meta = url.Meta
		req.Prompt = url.Message + "\n" + url.Url
		resolve = func(cmd *agentdv1.AnswerInteractionCommand) (interactionReply, error) {
			return interactionReply{accepted: cmd.GetApproved()}, nil
		}
	default:
		s.mu.Lock()
		s.controlLocked(&agentdv1.ControlEvent{
			Kind:    agentdv1.ControlEventKind_CONTROL_EVENT_KIND_WARNING,
			Message: "The ACP driver declined elicitation because it implements only form and URL modes",
		})
		s.mu.Unlock()
		return acpsdk.CreateElicitationResponse{Decline: &acpsdk.CreateElicitationDecline{}}, nil
	}

	reply, answered := s.ask(ctx, nativeID, readSessionTags(meta), req, resolve)
	switch {
	case reply.accepted:
		return acpsdk.CreateElicitationResponse{Accept: &acpsdk.CreateElicitationAccept{Content: reply.form}}, nil
	case !answered && ctx.Err() != nil:
		return acpsdk.CreateElicitationResponse{Cancel: &acpsdk.CreateElicitationCancel{}}, nil
	default:
		return acpsdk.CreateElicitationResponse{Decline: &acpsdk.CreateElicitationDecline{}}, nil
	}
}

func formResolver(req *agentdv1.InteractionRequest, schema acpsdk.ElicitationSchema) func(*agentdv1.AnswerInteractionCommand) (interactionReply, error) {
	keys := slices.Sorted(maps.Keys(schema.Properties))
	var key string
	var field acpsdk.ElicitationPropertySchema
	if len(keys) == 1 {
		key, field = keys[0], schema.Properties[keys[0]]
	} else if len(keys) == 2 && keys[1] == keys[0]+"_custom" {
		// OpenCode allows a custom string alongside a select field.
		key, field = keys[0], schema.Properties[keys[0]]
		req.AllowFreeText = true
	}
	req.Options, req.AllowMultiSelect = formOptions(field)
	req.AllowFreeText = req.AllowFreeText || len(keys) > 1 || (len(keys) == 1 && len(req.Options) == 0)
	if len(keys) > 1 && key == "" {
		if raw, err := json.Marshal(schema); err == nil {
			req.Prompt += "\nProvide a JSON object matching this schema: " + string(raw)
		}
	}
	return func(cmd *agentdv1.AnswerInteractionCommand) (interactionReply, error) {
		if !cmd.GetApproved() && len(cmd.GetSelectedOptions()) == 0 && cmd.GetAnswerText() == "" {
			return interactionReply{}, nil
		}
		form, err := formValues(cmd, schema, key, field)
		if err != nil {
			return interactionReply{}, err
		}
		return interactionReply{accepted: true, form: form}, nil
	}
}

func formValues(cmd *agentdv1.AnswerInteractionCommand, schema acpsdk.ElicitationSchema, key string, field acpsdk.ElicitationPropertySchema) (map[string]acpsdk.ElicitationContentValue, error) {
	content := make(map[string]acpsdk.ElicitationContentValue)
	selected, answer := cmd.GetSelectedOptions(), cmd.GetAnswerText()
	customKey := key + "_custom"
	switch {
	case key == "" && len(schema.Properties) > 0:
		if err := json.Unmarshal([]byte(answer), &content); err != nil || content == nil {
			return nil, errors.New("ACP form answer must be a JSON object")
		}
	case len(selected) > 0 && field.Array != nil:
		content[key] = acpsdk.NewElicitationContentValueStringArray(selected...)
	case len(selected) == 1 && field.String != nil:
		content[key] = acpsdk.NewElicitationContentValueString(selected[0])
	case len(selected) != 0:
		return nil, errors.New("invalid ACP form selection")
	case answer != "" && field.String != nil && schema.Properties[customKey].String == nil:
		content[key] = acpsdk.NewElicitationContentValueString(answer)
	case answer != "" && schema.Properties[customKey].String == nil:
		var v acpsdk.ElicitationContentValue
		if err := json.Unmarshal([]byte(answer), &v); err != nil {
			return nil, fmt.Errorf("invalid ACP form value for %q: %w", key, err)
		}
		content[key] = v
	}
	if answer != "" && schema.Properties[customKey].String != nil {
		content[customKey] = acpsdk.NewElicitationContentValueString(answer)
	}
	for _, name := range schema.Required {
		if _, ok := content[name]; !ok {
			if _, custom := content[name+"_custom"]; !custom {
				return nil, fmt.Errorf("ACP form requires %q", name)
			}
		}
	}
	for name, v := range content {
		if !validFormValue(schema.Properties[name], v) {
			return nil, fmt.Errorf("invalid ACP form value for %q", name)
		}
	}
	return content, nil
}

func validFormValue(field acpsdk.ElicitationPropertySchema, value acpsdk.ElicitationContentValue) bool {
	options, _ := formOptions(field)
	switch {
	case field.String != nil && value.String != nil:
		return len(options) == 0 || slices.Contains(options, string(*value.String))
	case field.Array != nil && value.StringArray != nil:
		for _, choice := range *value.StringArray {
			if !slices.Contains(options, choice) {
				return false
			}
		}
		return true
	case field.Boolean != nil:
		return value.Boolean != nil
	case field.Integer != nil:
		return value.Integer != nil
	case field.Number != nil:
		return value.Number != nil || value.Integer != nil
	default:
		return false
	}
}

func formOptions(field acpsdk.ElicitationPropertySchema) ([]string, bool) {
	var options []string
	switch {
	case field.String != nil:
		options = append(options, field.String.Enum...)
		for _, option := range field.String.OneOf {
			options = append(options, option.Const)
		}
	case field.Array != nil:
		items := field.Array.Items
		if items.String != nil {
			options = append(options, items.String.Enum...)
		}
		if items.Titled != nil {
			for _, option := range items.Titled.AnyOf {
				options = append(options, option.Const)
			}
		}
	}
	return slices.DeleteFunc(options, func(option string) bool { return strings.TrimSpace(option) == "" }), field.Array != nil
}
