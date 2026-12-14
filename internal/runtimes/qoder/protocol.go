package qoder

import (
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type object map[string]any
type frame struct {
	Type, Subtype, Status string
	ID                    string `json:"session_id"`
	RequestID             string `json:"request_id"`
	Parent                string `json:"parent_tool_use_id"`
	IsError               bool   `json:"is_error"`
	Request               struct {
		Subtype string
		Tool    string `json:"tool_name"`
		Input   json.RawMessage
	}
	Response struct {
		Subtype, Code, Error string
		RequestID            string `json:"request_id"`
		Response             struct {
			Version        int `json:"daemon_protocol_version"`
			Capabilities   []string
			Session        string `json:"session_id"`
			PermissionMode string
		}
	}
	Message struct{ Content json.RawMessage }
}

func (s *session) send(msg object) {
	if s.handle != "" {
		msg["session_id"] = s.handle
	}
	data, err := json.Marshal(msg)
	if err != nil || len(data) > 8<<20 {
		s.failure = errors.New("invalid Qoder request")
		return
	}
	select {
	case s.writes <- append(data, '\n'):
	default:
		s.failure = errors.New("Qoder write buffer full")
	}
}
func (s *session) request(method string, params object) {
	s.phase, s.expected = method, uuid.NewString()
	params["type"] = method
	s.send(object{"type": "control_request", "request_id": s.expected, "request": params})
}

// The daemon may send a pre-session result on login failure. Only the
// correlated private response can establish a session or classify that failure.
func (s *session) handshake(f frame) error {
	resp := f.Response
	if f.Type != "control_response" || resp.RequestID != s.expected {
		return nil
	}
	if resp.Subtype != "success" {
		if strings.HasPrefix(resp.Code, "AUTH_") || strings.Contains(strings.ToLower(resp.Error), "login") || strings.Contains(strings.ToLower(resp.Error), "not logged in") {
			return &spi.StartupError{Code: pb.FailureCode_FAILURE_CODE_AUTH_EXPIRED, Message: "Qoder CLI login required"}
		}
		if s.resume != "" && s.phase == "daemon.open_session" {
			return &spi.StartupError{Code: pb.FailureCode_FAILURE_CODE_RESUME_REJECTED, Message: "Qoder could not resume the requested session"}
		}
		return unsupported("a successful " + s.phase + " handshake")
	}
	data := resp.Response
	switch s.phase {
	case "daemon.initialize":
		if data.Version != 2 || !slices.Contains(data.Capabilities, "multi_session_v2") || !slices.Contains(data.Capabilities, "daemon_queries_v1") {
			return unsupported("daemon v2 session and query capabilities")
		}
		args := []string{"--print", "--input-format", "stream-json", "--output-format", "stream-json", "--permission-prompt-tool", "stdio", "--replay-user-messages", "--permission-mode", "default"}
		if s.resume != "" {
			args = append(args, "--resume", s.resume)
		}
		s.request("daemon.open_session", object{"cwd": s.cwd, "worker_args": args})
	case "daemon.open_session":
		id := f.ID
		if id == "" {
			id = data.Session
		}
		if !validID(id) || data.Session != "" && data.Session != id || s.resume != "" && id != s.resume {
			return unsupported("a matching native session UUID")
		}
		s.handle = id
		s.request("initialize", object{"cwd": s.cwd, "permissionMode": "default"})
	case "initialize":
		if f.ID != s.handle || data.PermissionMode != "default" {
			return unsupported("default permission mode readback")
		}
		s.request("get_settings", object{})
	case "get_settings":
		if f.ID != s.handle {
			return unsupported("matching settings session")
		}
		s.phase, s.expected = "", ""
		s.control(&pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_SESSION_OPENED, Capabilities: capabilities()})
		close(s.ready)
	}
	return s.failure
}

func (s *session) receive(line string) error {
	var f frame
	if json.Unmarshal([]byte(line), &f) != nil || f.Type == "" {
		return errors.New("invalid Qoder frame")
	}
	if f.Type == "keep_alive" {
		return nil
	}
	if s.handle != "" && f.ID != "" && f.ID != s.handle {
		return errors.New("unexpected Qoder session")
	}
	if f.Type == "status_event" {
		if f.Status == "daemon.session_updated" {
			return errors.New("Qoder session failed")
		}
		return nil
	}
	if s.phase != "" {
		return s.handshake(f)
	}
	if f.ID != s.handle {
		return errors.New("missing Qoder session identity")
	}
	switch f.Type {
	case "control_response":
		if s.interrupt != "" && f.Response.RequestID == s.interrupt && f.Response.Subtype != "success" {
			return errors.New("Qoder interrupt refused")
		}
		return nil
	case "control_request":
		return s.approve(f)
	case "control_cancel", "control_cancel_request":
		for id, p := range s.permissions {
			if p.id == f.RequestID {
				s.resolve(id)
			}
		}
		return nil
	}
	if s.turn == "" {
		return nil
	}
	// Only message and result frames are public. Session setup and settings
	// may contain local provider/account data and never cross the boundary.
	switch f.Type {
	case "assistant", "user", "result":
		s.emit(&pb.RecordEnvelope{Payload: &pb.RecordEnvelope_NativeFrame{NativeFrame: &pb.NativeFrame{ProtocolFamily: pb.ProtocolFamily_PROTOCOL_FAMILY_QODER, Direction: pb.FrameDirection_FRAME_DIRECTION_INBOUND, FrameType: f.Type, RawJson: line}}}, false)
	default:
		return nil
	}
	if f.Parent != "" {
		return nil
	}
	if f.Type == "result" {
		for id := range s.permissions {
			s.resolve(id)
		}
		var detail *pb.FailureDetail
		switch {
		case s.interrupt != "":
			s.outcome = pb.RunState_RUN_STATE_CANCELLED
		case f.IsError || f.Subtype != "success":
			s.outcome = pb.RunState_RUN_STATE_FAILED
			detail = &pb.FailureDetail{Code: pb.FailureCode_FAILURE_CODE_INTERNAL, Message: "Qoder turn failed"}
		default:
			s.outcome = pb.RunState_RUN_STATE_SUCCEEDED
		}
		s.control(&pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, RunState: s.outcome, Failure: detail, InputId: s.input, CommandId: s.command})
		s.turn, s.interrupt, s.cancelDeadline = "", "", nil
		return s.failure
	}
	var blocks []struct {
		Type, Text, Name, ID string
		Input, Content       json.RawMessage
		ToolID               string `json:"tool_use_id"`
		Failed               bool   `json:"is_error"`
	}
	if json.Unmarshal(f.Message.Content, &blocks) != nil {
		if f.Type == "user" {
			return nil
		}
		return errors.New("invalid Qoder assistant message")
	}
	for _, b := range blocks {
		switch {
		case f.Type == "assistant" && b.Type == "text":
			s.semantic(&pb.SemanticEvent{Kind: pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA, Text: b.Text})
		case f.Type == "assistant" && b.Type == "tool_use":
			s.semantic(&pb.SemanticEvent{Kind: pb.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_STARTED, ToolCallId: b.ID, ToolName: b.Name, ArgumentsJson: string(b.Input)})
		case f.Type == "user" && b.Type == "tool_result":
			s.semantic(&pb.SemanticEvent{Kind: pb.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_COMPLETED, ToolCallId: b.ToolID, ResultJson: string(b.Content), IsError: b.Failed})
		}
	}
	return s.failure
}
func (s *session) approve(f frame) error {
	if f.RequestID == "" || len(s.permissions) >= 16 {
		return errors.New("invalid or excessive Qoder requests")
	}
	if f.Request.Subtype != "can_use_tool" {
		s.send(object{"type": "control_response", "response": object{"request_id": f.RequestID, "subtype": "error", "error": "unsupported request"}})
		return s.failure
	}
	for _, p := range s.permissions {
		if p.id == f.RequestID {
			return errors.New("duplicate Qoder permission request")
		}
	}
	id := uuid.NewString()
	p := approval{id: f.RequestID, input: f.Request.Input, expires: time.Now().Add(s.timeout)}
	if s.turn == "" || s.interrupt != "" || f.Request.Tool == "" || len(p.input) == 0 || p.input[0] != '{' || s.mode == "unattended" {
		s.reply(p, false)
		return s.failure
	}
	if s.mode == "auto" {
		s.reply(p, true)
		return s.failure
	}
	s.permissions[id] = p
	s.control(&pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED, RunState: pb.RunState_RUN_STATE_WAITING_INTERACTION, Interaction: &pb.InteractionRequest{Kind: "approval", RequestId: id, Prompt: f.Request.Tool + " " + string(p.input), TimeoutSeconds: int32(s.timeout / time.Second), ExpiresAt: timestamppb.New(p.expires), TimeoutAction: "deny"}})
	return s.failure
}
func (s *session) reply(p approval, allow bool) {
	decision := object{"behavior": "deny", "message": "Permission denied"}
	if allow {
		decision = object{"behavior": "allow", "updatedInput": p.input}
	}
	s.send(object{"type": "control_response", "response": object{"subtype": "success", "request_id": p.id, "response": decision}})
}
func (s *session) resolve(id string) {
	delete(s.permissions, id)
	s.control(&pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_RESOLVED, Interaction: &pb.InteractionRequest{Kind: "approval", RequestId: id}})
}
func (s *session) answer(id string, allow bool) {
	s.reply(s.permissions[id], allow)
	s.resolve(id)
}
