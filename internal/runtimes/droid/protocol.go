package droid

import (
	"encoding/json"
	"errors"
	"os"
	"strings"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type fields map[string]any
type settings struct{ ModelID, ReasoningEffort, AutonomyMode, AutonomyLevel string }
type tool struct {
	ID, Name string
	Input    json.RawMessage
}
type notification struct {
	Type, TurnID, TextDelta, ToolUseID, Reason string
	Settings                                   settings
	ToolUse                                    tool
	Content                                    json.RawMessage
	IsError                                    bool
	TokenUsage                                 *struct {
		InputTokens, OutputTokens                            *int64
		CacheReadTokens, CacheCreationTokens, ThinkingTokens int64
	}
}
type message struct {
	JSONRPC, FactoryAPIVersion, Type, ID, Method string
	Error                                        *struct{ Code int }
	Result                                       json.RawMessage
	Params                                       struct {
		SessionID    string
		Notification notification
		Options      []struct{ Value string }
		ToolUses     []struct{ ToolUse tool }
	}
}

func (s *session) send(frame fields) {
	if s.fatal != nil {
		return
	}
	frame["jsonrpc"] = "2.0"
	frame["factoryApiVersion"] = "1.0.0"
	data, err := json.Marshal(frame)
	if err != nil || len(data) > 16<<20 {
		s.fatal = errors.New("invalid Droid request")
		return
	}
	select {
	case s.writes <- append(data, '\n'):
		kind, _ := frame["method"].(string)
		if kind == "" {
			kind = "response"
		}
		s.native(kind, string(data), pb.FrameDirection_FRAME_DIRECTION_OUTBOUND)
	default:
		s.fatal = errors.New("Droid write queue exhausted")
	}
}

func (s *session) request(method string, params fields) string {
	id := uuid.NewString()
	s.send(fields{"type": "request", "id": id, "method": "droid." + method, "params": params})
	return id
}

func (s *session) open() {
	if s.handle != "" {
		s.openID = s.request("load_session", fields{"sessionId": s.handle, "messageLimit": 1})
		return
	}
	p := fields{"machineId": uuid.NewString(), "cwd": s.workdir, "autonomyMode": "normal", "autonomyLevel": "off"}
	if s.model != "" {
		p["modelId"] = s.model
	}
	if s.effort != "" {
		p["reasoningEffort"] = s.effort
	}
	if s.system != "" {
		p["systemPrompt"] = s.system
	}
	s.openID = s.request("initialize_session", p)
}

func (s *session) confirm(m message) error {
	var r struct {
		SessionID, Cwd           string
		Settings                 settings
		IsAgentLoopInProgress    bool
		PendingMessageRequestIDs []string
		PendingAttentionRequests []json.RawMessage
	}
	if m.Error != nil {
		if s.handle != "" {
			return &spi.StartupError{Code: pb.FailureCode_FAILURE_CODE_RESUME_REJECTED, Message: "Droid rejected resume"}
		}
		return errors.New("Droid rejected session creation")
	}
	if json.Unmarshal(m.Result, &r) != nil || r.IsAgentLoopInProgress || len(r.PendingMessageRequestIDs) > 0 || len(r.PendingAttentionRequests) > 0 {
		return errors.New("invalid or busy Droid session")
	}
	if s.handle != "" {
		a, err1 := os.Stat(s.workdir)
		b, err2 := os.Stat(r.Cwd)
		if err1 != nil || err2 != nil || !os.SameFile(a, b) || r.SessionID != "" && r.SessionID != s.handle {
			return &spi.StartupError{Code: pb.FailureCode_FAILURE_CODE_RESUME_UNSAFE, Message: "Droid resume workspace or identity mismatch"}
		}
	} else {
		if len(r.SessionID) != 36 || uuid.Validate(r.SessionID) != nil {
			return errors.New("invalid Droid session ID")
		}
		s.handle = r.SessionID
	}
	cfg := r.Settings
	if cfg.AutonomyLevel != "off" || cfg.AutonomyMode != "normal" {
		return unsupported("session must report normal permissions with autonomy off")
	}
	if s.model != "" && cfg.ModelID != s.model || s.effort != "" && cfg.ReasoningEffort != s.effort {
		return unsupported("effective model or reasoning effort mismatch")
	}
	s.openID = ""
	s.control(&pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_SESSION_OPENED, RunState: pb.RunState_RUN_STATE_RUNNING, Capabilities: capabilities()})
	if s.fatal == nil {
		close(s.ready)
	}
	return s.fatal
}

func (s *session) receive(raw string) error {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	var m message
	if json.Unmarshal([]byte(raw), &m) != nil || m.JSONRPC != "2.0" || m.FactoryAPIVersion != "1.0.0" {
		return errors.New("invalid Droid stream-jsonrpc message")
	}
	kind := m.Method
	if kind == "" {
		kind = m.Type
	}
	if m.Method == "droid.session_notification" {
		kind = m.Params.Notification.Type
	}
	s.native(kind, raw, pb.FrameDirection_FRAME_DIRECTION_INBOUND)
	switch m.Type {
	case "response":
		if m.ID == "" {
			return errors.New("missing Droid response ID")
		}
		switch m.ID {
		case s.openID:
			return s.confirm(m)
		case s.addID:
			if m.Error != nil || len(m.Result) == 0 || m.Result[0] != '{' {
				return errors.New("Droid rejected prompt")
			}
			if s.command != "" {
				s.control(&pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_DELIVERY_ACK, InputId: s.inputID, CommandId: s.command, DeliveryStatus: pb.DeliveryStatus_DELIVERY_STATUS_STARTED})
			}
			s.addID, s.addTimeout = "", nil
			s.accepted <- s.fatal
			s.accepted = nil
		case s.interruptID:
			if m.Error != nil {
				return errors.New("Droid rejected cancellation")
			}
		}
	case "notification":
		if m.Method != "droid.session_notification" || s.openID != "" {
			return nil
		}
		if m.Params.SessionID != "" && m.Params.SessionID != s.handle {
			return nil
		}
		return s.notification(m.Params.Notification)
	case "request":
		return s.permission(m)
	default:
		return errors.New("unexpected Droid message type")
	}
	return s.fatal
}

func (s *session) notification(n notification) error {
	if n.Type == "settings_updated" {
		cfg := n.Settings
		if cfg.AutonomyMode != "" && cfg.AutonomyMode != "normal" || cfg.AutonomyLevel != "" && cfg.AutonomyLevel != "off" {
			return errors.New("Droid autonomy changed unexpectedly")
		}
	}
	if s.turn == "" || n.TurnID != "" && n.TurnID != s.turn {
		return nil
	}
	switch n.Type {
	case "assistant_text_delta":
		if n.TextDelta != "" {
			s.semantic(&pb.SemanticEvent{Kind: pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA, Text: n.TextDelta})
		}
	case "tool_call":
		s.semantic(&pb.SemanticEvent{Kind: pb.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_STARTED, ToolCallId: n.ToolUse.ID, ToolName: n.ToolUse.Name, ArgumentsJson: string(n.ToolUse.Input)})
	case "tool_result":
		s.semantic(&pb.SemanticEvent{Kind: pb.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_COMPLETED, ToolCallId: n.ToolUseID, ResultJson: string(n.Content), IsError: n.IsError})
	case "agent_turn_completed":
		if n.TurnID == "" {
			return errors.New("Droid completion missing turn ID")
		}
		if u := n.TokenUsage; u != nil && u.InputTokens != nil && u.OutputTokens != nil && *u.InputTokens >= 0 && *u.OutputTokens >= 0 && u.CacheCreationTokens >= 0 && u.CacheReadTokens >= 0 && u.ThinkingTokens >= 0 {
			s.control(&pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_USAGE_REPORTED, Usage: &pb.UsageMetrics{Source: pb.UsageSource_USAGE_SOURCE_RUNTIME_REPORTED, Scope: pb.UsageScope_USAGE_SCOPE_DELTA, InputTokens: *u.InputTokens, OutputTokens: *u.OutputTokens, CacheReadTokens: u.CacheReadTokens, CacheWriteTokens: u.CacheCreationTokens, ReasoningTokens: u.ThinkingTokens}})
		}
		switch n.Reason {
		case "completed":
			s.status = pb.RunState_RUN_STATE_SUCCEEDED
		case "cancelled":
			s.status = pb.RunState_RUN_STATE_CANCELLED
			s.detail = &pb.FailureDetail{Code: pb.FailureCode_FAILURE_CODE_CANCELLED, Message: "Droid cancelled turn"}
		default:
			code := pb.FailureCode_FAILURE_CODE_INTERNAL
			switch n.Reason {
			case "model_authentication_failed":
				code = pb.FailureCode_FAILURE_CODE_AUTH_EXPIRED
			case "model_rate_limited":
				code = pb.FailureCode_FAILURE_CODE_RATE_LIMITED
			case "model_usage_exhausted":
				code = pb.FailureCode_FAILURE_CODE_BUDGET_EXCEEDED
			}
			s.status = pb.RunState_RUN_STATE_FAILED
			s.detail = &pb.FailureDetail{Code: code, Message: "Droid did not complete turn"}
		}
		s.endTurn(false)
	}
	return s.fatal
}

func (s *session) permission(m message) error {
	if m.ID == "" || len(s.pending) >= 64 {
		return errors.New("invalid or excessive Droid requests")
	}
	for _, p := range s.pending {
		if p.wire == m.ID {
			return errors.New("duplicate Droid request")
		}
	}
	once, cancel := false, false
	for _, opt := range m.Params.Options {
		switch opt.Value {
		case "proceed_once":
			once = true
		case "cancel":
			cancel = true
		}
	}
	if m.Method != "droid.request_permission" || !cancel {
		s.send(fields{"type": "response", "id": m.ID, "error": fields{"code": -32601, "message": "unsupported callback"}})
		return s.fatal
	}
	valid := (m.Params.SessionID == "" || m.Params.SessionID == s.handle) && once && s.turn != "" && s.interruptID == "" && len(m.Params.ToolUses) > 0 && s.mode != "unattended"
	for _, entry := range m.Params.ToolUses {
		t := entry.ToolUse
		if t.Name == "" || t.ID == "" || len(t.Input) == 0 || t.Input[0] != '{' {
			valid = false
		}
	}
	if !valid || s.mode == "auto" {
		s.answer(m.ID, valid)
		return s.fatal
	}
	id := uuid.NewString()
	expires := time.Now().Add(s.ttl)
	s.pending[id] = permission{wire: m.ID, expires: expires}
	summary, _ := json.Marshal(m.Params.ToolUses)
	s.control(&pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED, RunState: pb.RunState_RUN_STATE_WAITING_INTERACTION, Interaction: &pb.InteractionRequest{RequestId: id, Kind: "approval", Prompt: string(summary), ExpiresAt: timestamppb.New(expires), TimeoutSeconds: int32(s.ttl / time.Second), TimeoutAction: "deny"}})
	return s.fatal
}

func (s *session) answer(wire string, approve bool) {
	option := "cancel"
	if approve {
		option = "proceed_once"
	}
	s.send(fields{"type": "response", "id": wire, "result": fields{"selectedOption": option}})
}

func (s *session) resolved(id string) {
	delete(s.pending, id)
	s.control(&pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_RESOLVED, Interaction: &pb.InteractionRequest{RequestId: id, Kind: "approval"}})
}

func (s *session) resolve(id string, approved bool) {
	s.answer(s.pending[id].wire, approved)
	s.resolved(id)
}
