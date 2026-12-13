package claude

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

type controlRequest struct {
	Subtype        string
	ToolName       string `json:"tool_name"`
	Title          string
	Description    string
	DecisionReason string `json:"decision_reason"`
	Prompt         string
	Options        []string
	MultiSelect    bool `json:"multi_select"`
	Input          json.RawMessage
}

type question struct {
	Text        string `json:"question"`
	MultiSelect bool   `json:"multiSelect"`
	Options     []struct{ Label string }
}

type pendingInteraction struct {
	hostID    string
	parent    string
	request   controlRequest
	questions []question
}

type permissionResponse struct {
	Behavior     string          `json:"behavior"`
	UpdatedInput json.RawMessage `json:"updatedInput,omitempty"`
	Message      string          `json:"message,omitempty"`
}

type wireResponse struct {
	Type     string `json:"type"`
	Response struct {
		Subtype   string              `json:"subtype"`
		RequestID string              `json:"request_id"`
		Payload   *permissionResponse `json:"response,omitempty"`
		Error     string              `json:"error,omitempty"`
	} `json:"response"`
}

func (s *session) handleInteraction(f frame) error {
	if f.RequestID == "" {
		return fmt.Errorf("Claude control request is missing an ID")
	}
	if _, duplicate := s.interactions[f.RequestID]; duplicate {
		return nil
	}
	ctx := context.Background()
	req := f.Request
	switch req.Subtype {
	case "can_use_tool", "approval", "question":
	default:
		return s.sendInteractionResponse(ctx, f.RequestID, nil, "unsupported Claude control request")
	}

	if s.mcpPolicy != nil && req.Subtype == "can_use_tool" && req.ToolName == "" {
		return s.deny(ctx, f.RequestID, "Claude tool identity is missing")
	}
	if s.mcpPolicy != nil && strings.HasPrefix(req.ToolName, "mcp__") {
		serverName, _, _ := strings.Cut(strings.TrimPrefix(req.ToolName, "mcp__"), "__")
		server := s.mcpPolicy.servers[serverName]
		locked, verified := s.mcpPolicy.allowed[req.ToolName]
		if server == nil || len(server.GetAllowedTools()) != 0 && !verified {
			return s.deny(ctx, f.RequestID, "Claude MCP tool is outside the verified allowed_tools policy")
		}
		if req.Subtype == "can_use_tool" && s.active != nil && !s.isStopping() && verified &&
			(s.approvalMode == "auto" || s.approvalMode == "auto_safe" && locked) {
			return s.sendInteractionResponse(ctx, f.RequestID, &permissionResponse{Behavior: "allow", UpdatedInput: req.Input}, "")
		}
	} else if s.mcpPolicy == nil && req.Subtype == "can_use_tool" && !s.isStopping() && s.active != nil && s.lockedTools.Allows(req.ToolName) {
		return s.sendInteractionResponse(ctx, f.RequestID, &permissionResponse{Behavior: "allow", UpdatedInput: req.Input}, "")
	}
	if !s.hostMode || s.isStopping() {
		reason := "Claude prompt denied in unattended mode"
		if s.isStopping() {
			reason = "Claude prompt denied during close"
		}
		if err := s.deny(ctx, f.RequestID, reason); err != nil {
			return err
		}
		s.control(f.Parent, &pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_WARNING, Message: reason})
		s.interactionResolved(f.Parent, s.hostIDs.Allocate(f.RequestID), reason)
		return nil
	}
	pending := pendingInteraction{hostID: s.hostIDs.Allocate(f.RequestID), parent: f.Parent, request: req}
	interaction := &pb.InteractionRequest{RequestId: pending.hostID, Kind: "approval"}
	if req.ToolName == "AskUserQuestion" || req.Subtype == "question" {
		var input struct{ Questions []question }
		_ = json.Unmarshal(req.Input, &input)
		pending.questions = input.Questions
		interaction.Kind, interaction.AllowFreeText = "question", true
		interaction.Prompt, interaction.Options = req.Prompt, req.Options
		interaction.AllowMultiSelect = req.MultiSelect
		var prompts []string
		for _, q := range pending.questions {
			prompts = append(prompts, q.Text)
			interaction.AllowMultiSelect = interaction.AllowMultiSelect || q.MultiSelect
			for _, option := range q.Options {
				interaction.Options = append(interaction.Options, option.Label)
			}
		}
		if len(prompts) > 0 {
			interaction.Prompt = strings.Join(prompts, "\n")
		}
	} else {
		interaction.Prompt = firstNonempty(req.Prompt, req.Title, req.Description, req.DecisionReason, "Allow "+req.ToolName+"?")
	}
	interaction.Prompt = s.scrubDiagnostic(interaction.Prompt)
	interaction.Options = append([]string(nil), interaction.Options...)
	for i, option := range interaction.Options {
		interaction.Options[i] = s.scrubDiagnostic(option)
	}
	if s.wireByHost == nil {
		s.wireByHost = make(map[string]string)
	}
	s.wireByHost[pending.hostID] = f.RequestID
	s.interactions[f.RequestID] = pending
	s.control(f.Parent, &pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED,
		Interaction: interaction, RunState: pb.RunState_RUN_STATE_WAITING_INTERACTION})
	return nil
}

func (s *session) AnswerInteraction(ctx context.Context, cmd *pb.AnswerInteractionCommand) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.isStopping() {
		return errClosed
	}
	id := s.wireByHost[cmd.GetRequestId()]
	pending, ok := s.interactions[id]
	if !ok || pending.hostID != cmd.GetRequestId() {
		return fmt.Errorf("Claude interaction %q is not pending", cmd.GetRequestId())
	}
	input, approved, err := pending.answer(cmd)
	if err != nil {
		return err
	}
	reason := "Claude interaction denied"
	if approved {
		err = s.sendInteractionResponse(ctx, id, &permissionResponse{Behavior: "allow", UpdatedInput: input}, "")
		reason = "Claude interaction answered"
	} else {
		err = s.deny(ctx, id, reason)
	}
	if err != nil {
		return err
	}
	s.resolveInteraction(id, reason)
	return nil
}

func (p pendingInteraction) answer(cmd *pb.AnswerInteractionCommand) (json.RawMessage, bool, error) {
	if p.request.ToolName != "AskUserQuestion" && p.request.Subtype != "question" {
		return p.request.Input, cmd.GetApproved(), nil
	}
	if cmd.GetAnswerText() == "" && len(cmd.GetSelectedOptions()) == 0 {
		if cmd.GetApproved() {
			return nil, false, fmt.Errorf("Claude question needs an answer")
		}
		return nil, false, nil
	}
	updated := make(map[string]json.RawMessage)
	if len(p.request.Input) != 0 {
		if err := json.Unmarshal(p.request.Input, &updated); err != nil || updated == nil {
			return nil, false, fmt.Errorf("invalid input for Claude question")
		}
	}
	questions := p.questions
	if len(questions) == 0 {
		questions = []question{{Text: p.request.Prompt, MultiSelect: p.request.MultiSelect}}
	}
	answers := make(map[string]string, len(questions))
	options := cmd.GetSelectedOptions()
	switch {
	case len(questions) == 1:
		if !questions[0].MultiSelect && len(options) > 1 {
			return nil, false, fmt.Errorf("Claude question accepts a single answer")
		}
		answers[questions[0].Text] = firstNonempty(cmd.GetAnswerText(), strings.Join(options, ", "))
	case cmd.GetAnswerText() != "":
		if err := json.Unmarshal([]byte(cmd.GetAnswerText()), &answers); err != nil {
			return nil, false, fmt.Errorf("supply answers to multiple Claude questions as a JSON object keyed by question text")
		}
	case len(options) == len(questions):
		for i, q := range questions {
			answers[q.Text] = options[i]
		}
	}
	for _, q := range questions {
		if answers[q.Text] == "" {
			return nil, false, fmt.Errorf("missing answer to Claude question %q", q.Text)
		}
	}
	updated["answers"], _ = json.Marshal(answers)
	raw, err := json.Marshal(updated)
	return raw, true, err
}

func (s *session) sendInteractionResponse(ctx context.Context, id string, payload *permissionResponse, message string) error {
	out := wireResponse{Type: "control_response"}
	out.Response.Subtype = "success"
	out.Response.RequestID, out.Response.Payload = id, payload
	if message != "" {
		out.Response.Subtype, out.Response.Error = "error", message
	}
	return s.write(ctx, out)
}

func (s *session) deny(ctx context.Context, id, reason string) error {
	return s.sendInteractionResponse(ctx, id, &permissionResponse{Behavior: "deny", Message: reason}, "")
}

func (s *session) resolveInteraction(id, reason string) {
	if pending, ok := s.interactions[id]; ok {
		delete(s.interactions, id)
		delete(s.wireByHost, pending.hostID)
		s.interactionResolved(pending.parent, pending.hostID, reason)
	}
}

func (s *session) interactionResolved(parent, id, reason string) {
	s.control(parent, &pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_RESOLVED,
		Interaction: &pb.InteractionRequest{RequestId: id}, Message: reason})
}

func (s *session) finishInteractionRequests(reason string) {
	for _, id := range s.interactionIDs() {
		s.resolveInteraction(id, reason)
	}
}

func (s *session) denyPending() {
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, id := range s.interactionIDs() {
		const reason = "Claude prompt denied during close"
		if err := s.deny(ctx, id, reason); err != nil {
			break
		}
		s.resolveInteraction(id, reason)
	}
}

func (s *session) interactionIDs() []string {
	ids := make([]string, 0, len(s.interactions))
	for id := range s.interactions {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

func firstNonempty(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}
