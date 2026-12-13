package codex

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

type question struct {
	ID       string `json:"id"`
	Question string `json:"question"`
	IsOther  bool   `json:"isOther"`
	IsSecret bool   `json:"isSecret"`
	Options  []struct {
		Label string `json:"label"`
	} `json:"options"`
}

type questionAnswer struct {
	Answers []string `json:"answers"`
}

type interaction struct {
	wireID        json.RawMessage
	method        string
	serverName    string
	environmentID string
	threadID      string
	emptyForm     bool
	mode          string
	formFields    bool
	at            recordLocation
	permissions   json.RawMessage
	requests      []*agentdv1.InteractionRequest
	questions     []question
	answers       map[string]questionAnswer
	sending       bool
}

// Only accept a simple object schema whose properties are explicitly empty.
func emptyObjectSchema(raw json.RawMessage) bool {
	var schema map[string]json.RawMessage
	if json.Unmarshal(raw, &schema) != nil || string(schema["type"]) != `"object"` {
		return false
	}
	var properties map[string]json.RawMessage
	if json.Unmarshal(schema["properties"], &properties) != nil || properties == nil || len(properties) != 0 {
		return false
	}
	for key, value := range schema {
		switch key {
		case "type", "properties", "title", "description", "$schema":
		case "required":
			var required []string
			if json.Unmarshal(value, &required) != nil || required == nil || len(required) != 0 {
				return false
			}
		case "additionalProperties":
			if string(value) != "false" {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func parseInteraction(msg rpcMessage, at recordLocation) (*interaction, error) {
	var params struct {
		ServerName      string          `json:"serverName"`
		EnvironmentID   json.RawMessage `json:"environmentId"`
		ThreadID        string          `json:"threadId"`
		Mode            string          `json:"mode"`
		RequestedSchema json.RawMessage `json:"requestedSchema"`
		Reason          string          `json:"reason"`
		Command         string          `json:"command"`
		Message         string          `json:"message"`
		Permissions     json.RawMessage `json:"permissions"`
		Questions       []question      `json:"questions"`
	}
	if len(msg.Params) != 0 {
		if err := json.Unmarshal(msg.Params, &params); err != nil {
			return nil, err
		}
	}
	p := &interaction{wireID: msg.ID, method: msg.Method, at: at, permissions: params.Permissions}
	id := string(msg.ID)
	if len(id) == 0 {
		return nil, errors.New("missing codex request ID")
	}
	if id[0] == '"' {
		_ = json.Unmarshal(msg.ID, &id)
	}
	switch p.method {
	case "item/commandExecution/requestApproval", "item/fileChange/requestApproval", "item/permissions/requestApproval",
		"execCommandApproval", "applyPatchApproval":
		prompt := params.Reason
		if params.Command != "" {
			prompt = strings.TrimSpace(prompt + "\n" + params.Command)
		}
		if prompt == "" {
			prompt = p.method
		}
		p.requests = []*agentdv1.InteractionRequest{{RequestId: id, Kind: "approval", Prompt: boundedText(prompt)}}
	case "item/tool/requestUserInput":
		if len(params.Questions) == 0 || len(params.Questions) > 32 {
			return nil, errors.New("invalid number of codex questions")
		}
		p.questions = params.Questions
		p.answers = make(map[string]questionAnswer, len(p.questions))
		seen := make(map[string]bool, len(p.questions))
		for i, q := range p.questions {
			if q.ID == "" || seen[q.ID] {
				return nil, errors.New("missing or duplicate codex question ID")
			}
			seen[q.ID] = true
			requestID := id
			if len(p.questions) > 1 {
				requestID = fmt.Sprintf("%s:%d", id, i+1)
			}
			ask := &agentdv1.InteractionRequest{
				RequestId: requestID, Kind: "question", Prompt: boundedText(q.Question),
				AllowFreeText: q.IsOther || len(q.Options) == 0, AllowMultiSelect: true,
			}
			if q.IsSecret {
				ask.Kind = spi.InteractionKindSecret
			}
			for _, option := range q.Options {
				ask.Options = append(ask.Options, boundedText(option.Label))
			}
			p.requests = append(p.requests, ask)
		}
	case "mcpServer/elicitation/request":
		p.serverName = params.ServerName
		p.mode = params.Mode
		p.environmentID, p.threadID = string(params.EnvironmentID), params.ThreadID
		p.emptyForm = params.Mode == "form" && emptyObjectSchema(params.RequestedSchema)
		p.formFields = params.Mode != "url" && !p.emptyForm
		kind := "approval"
		if p.formFields {
			kind = "question"
		}
		p.requests = []*agentdv1.InteractionRequest{{
			RequestId: id, Kind: kind, Prompt: boundedText(params.Message), AllowFreeText: p.formFields,
		}}
	default:
		return nil, nil
	}
	return p, nil
}

func (s *session) rejectRequest(id json.RawMessage, code int, message string) bool {
	return s.sendAutomaticResponse(id, nil, &rpcError{Code: code, Message: message})
}

func (s *session) sendAutomaticResponse(id json.RawMessage, result any, rejection *rpcError) bool {
	ctx, cancel := context.WithTimeout(context.Background(), rpcTimeout)
	defer cancel()
	if err := s.respond(ctx, id, result, rejection); err != nil {
		s.processFailure("could not respond to a codex server request")
		return false
	}
	return true
}

func (s *session) handleInteraction(msg rpcMessage, at recordLocation) bool {
	p, err := parseInteraction(msg, at)
	if err != nil {
		return s.rejectRequest(msg.ID, -32602, "invalid codex interaction parameters")
	}
	if p == nil {
		return s.rejectRequest(msg.ID, -32601, "agentd does not handle this codex server request")
	}
	wireID := string(p.wireID)
	s.mu.Lock()
	if s.interactions[wireID] != nil {
		// A retransmitted request is still awaiting its original response.
		s.mu.Unlock()
		return true
	}
	locked := p.method == "mcpServer/elicitation/request" && p.emptyForm && p.threadID != "" &&
		p.threadID == s.nativeID && p.environmentID != "" && s.lockedMCP[p.serverName] == p.environmentID
	s.mu.Unlock()
	if locked && s.mayAutoAcceptMCP() {
		result, _ := p.result(&agentdv1.AnswerInteractionCommand{Approved: true})
		return s.sendAutomaticResponse(p.wireID, result, nil)
	}
	if !s.hostQuestions {
		result, _ := p.result(nil)
		if !s.sendAutomaticResponse(p.wireID, result, nil) {
			return false
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		const reason = "Codex interaction declined because host interaction is disabled"
		s.emitLocked(at, &agentdv1.ControlEvent{Kind: agentdv1.ControlEventKind_CONTROL_EVENT_KIND_WARNING, Message: reason})
		for _, req := range p.requests {
			req.RequestId = s.hostIDs.Allocate(req.RequestId)
			s.emitLocked(at, &agentdv1.ControlEvent{
				Kind: agentdv1.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_RESOLVED, Message: reason,
				Interaction: resolutionRequest(req, false),
			})
		}
		return true
	}
	s.mu.Lock()
	if len(s.interactions) >= maxQueue {
		s.mu.Unlock()
		return s.rejectRequest(msg.ID, -32600, "too many pending codex requests")
	}
	for _, request := range p.requests {
		request.RequestId = s.hostIDs.Allocate(request.RequestId)
		s.emitLocked(at, &agentdv1.ControlEvent{
			Kind:        agentdv1.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED,
			Interaction: request, RunState: agentdv1.RunState_RUN_STATE_WAITING_INTERACTION,
		})
	}
	s.interactions[wireID] = p
	s.mu.Unlock()

	return true
}

func (s *session) findInteractionLocked(id string) (*interaction, int) {
	for _, p := range s.interactions {
		for i, r := range p.requests {
			if r.GetRequestId() == id {
				return p, i
			}
		}
	}
	return nil, 0
}

func resolutionRequest(req *agentdv1.InteractionRequest, host bool) *agentdv1.InteractionRequest {
	if req.GetKind() == spi.InteractionKindSecret {
		return &agentdv1.InteractionRequest{RequestId: req.GetRequestId(), Kind: req.GetKind()}
	}
	if !host {
		return &agentdv1.InteractionRequest{RequestId: req.GetRequestId()}
	}
	return req
}

func (s *session) resolveInteractionLocked(p *interaction) {
	if p == nil || s.interactions[string(p.wireID)] != p {
		return
	}
	delete(s.interactions, string(p.wireID))
	for _, request := range p.requests {
		s.emitLocked(p.at, &agentdv1.ControlEvent{
			Kind: agentdv1.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_RESOLVED, Interaction: resolutionRequest(request, true),
		})
	}
}

func (s *session) AnswerInteraction(ctx context.Context, cmd *agentdv1.AnswerInteractionCommand) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	p, index := s.findInteractionLocked(cmd.GetRequestId())
	if !s.hostQuestions || p == nil || p.sending {
		s.mu.Unlock()
		return fmt.Errorf("codex interaction %q is not pending", cmd.GetRequestId())
	}
	if len(p.questions) != 0 {
		q := p.questions[index]
		if _, answered := p.answers[q.ID]; answered {
			s.mu.Unlock()
			return fmt.Errorf("codex question %q was already answered", cmd.GetRequestId())
		}
		answers := append([]string{}, cmd.GetSelectedOptions()...)
		if text := cmd.GetAnswerText(); text != "" {
			answers = append(answers, text)
		}
		if q.IsSecret && s.host != nil {
			for _, value := range answers {
				s.host.RegisterSecret(value)
			}
		}
		p.answers[q.ID] = questionAnswer{Answers: answers}
		if len(p.answers) < len(p.questions) {
			s.mu.Unlock()
			return nil
		}
	}
	result, err := p.result(cmd)
	if err != nil {
		s.mu.Unlock()
		return err
	}
	p.sending = true
	s.mu.Unlock()

	ctx, cancel := context.WithTimeout(ctx, rpcTimeout)
	defer cancel()
	if err := s.respond(ctx, p.wireID, result, nil); err != nil {
		var unsent *unsentError
		if errors.As(err, &unsent) {
			s.mu.Lock()
			p.sending = false
			if len(p.questions) != 0 {
				delete(p.answers, p.questions[index].ID)
			}
			s.mu.Unlock()
		} else {
			s.processFailure("codex interaction response could not be confirmed")
		}
		return err
	}
	s.mu.Lock()
	s.resolveInteractionLocked(p)
	s.mu.Unlock()
	return nil
}

func (p *interaction) result(cmd *agentdv1.AnswerInteractionCommand) (any, error) {
	switch p.method {
	case "item/tool/requestUserInput":
		return struct {
			Answers map[string]questionAnswer `json:"answers"`
		}{p.answers}, nil
	case "item/permissions/requestApproval":
		permissions := json.RawMessage(`{}`)
		if cmd.GetApproved() && len(p.permissions) != 0 && string(p.permissions) != "null" {
			permissions = p.permissions
		}
		return struct {
			Permissions json.RawMessage `json:"permissions"`
			Scope       string          `json:"scope"`
		}{permissions, "turn"}, nil
	case "mcpServer/elicitation/request":
		result := struct {
			Action  string          `json:"action"`
			Content json.RawMessage `json:"content,omitempty"`
		}{Action: "decline"}
		if cmd.GetApproved() {
			content := strings.TrimSpace(cmd.GetAnswerText())
			if content == "" && !p.formFields {
				result.Action = "accept"
				if p.mode != "url" {
					result.Content = json.RawMessage("{}")
				}
				return result, nil
			}
			if !strings.HasPrefix(content, "{") || !json.Valid([]byte(content)) {
				return nil, errors.New("codex MCP elicitation requires a JSON object answer")
			}
			result.Action, result.Content = "accept", json.RawMessage(content)
		}
		return result, nil
	default:
		decision := "decline"
		if cmd.GetApproved() {
			decision = "accept"
		}
		if p.method == "execCommandApproval" || p.method == "applyPatchApproval" {
			decision = "denied"
			if cmd.GetApproved() {
				decision = "approved"
			}
		}
		return struct {
			Decision string `json:"decision"`
		}{decision}, nil
	}
}
