package claude

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

const (
	initializeID = "agentd-initialize"
	maxRawFrame  = 128 * 1024
	maxLine      = 8 * 1024 * 1024
)

type frame struct {
	Type, Subtype string
	SessionID     string `json:"session_id"`
	Parent        string `json:"parent_tool_use_id"`
	Message       message
	Event         partialEvent
	RequestID     string `json:"request_id"`
	Request       controlRequest
	Response      struct {
		Subtype   string
		RequestID string `json:"request_id"`
		Error     string
	}
	IsError bool `json:"is_error"`
	Error   string
	Errors  []string
	Result  string
	Usage   struct {
		Input         int64 `json:"input_tokens"`
		Output        int64 `json:"output_tokens"`
		CacheRead     int64 `json:"cache_read_input_tokens"`
		CacheCreation int64 `json:"cache_creation_input_tokens"`
	}
	TotalCost float64 `json:"total_cost_usd"`
}

type message struct {
	ID      string
	Content json.RawMessage
}

type block struct {
	Type, ID, Name, Text, Thinking string
	Input                          json.RawMessage
	Content                        json.RawMessage
	ToolUseID                      string `json:"tool_use_id"`
	IsError                        bool   `json:"is_error"`
	PartialJSON                    string `json:"partial_json"`
}

type partialEvent struct {
	Type         string
	Index        int
	Message      message
	ContentBlock block `json:"content_block"`
	Delta        block
}

type wireRequest struct {
	Type      string `json:"type"`
	RequestID string `json:"request_id"`
	Request   struct {
		Subtype string `json:"subtype"`
	} `json:"request"`
}

func newControlRequest(subtype, id string) wireRequest {
	req := wireRequest{Type: "control_request", RequestID: id}
	req.Request.Subtype = subtype
	return req
}

func makeUserMessage(nativeID string, content any) any {
	if nativeID == "" {
		nativeID = "default"
	}
	msg := struct {
		Type      string  `json:"type"`
		SessionID string  `json:"session_id"`
		Parent    *string `json:"parent_tool_use_id"`
		Message   struct {
			Role    string `json:"role"`
			Content any    `json:"content"`
		} `json:"message"`
	}{Type: "user", SessionID: nativeID}
	msg.Message.Role, msg.Message.Content = "user", content
	return msg
}

// readLine always consumes through the delimiter, even when a frame exceeds
// the decode budget. That frame cannot corrupt the next NDJSON record.
func readLine(r *bufio.Reader) ([]byte, bool, error) {
	var line []byte
	tooLarge := false
	for {
		part, err := r.ReadSlice('\n')
		part = bytes.TrimSuffix(part, []byte{'\n'})
		left := maxLine - len(line)
		if len(part) > left {
			part, tooLarge = part[:left], true
		}
		line = append(line, part...)
		if !errors.Is(err, bufio.ErrBufferFull) {
			return bytes.TrimSuffix(line, []byte{'\r'}), tooLarge, err
		}
	}
}

func (s *session) handleFrame(line []byte, tooLarge bool) error {
	var f frame
	var decodeErr error
	if tooLarge {
		f = prefixMetadata(line[:maxRawFrame])
		decodeErr = fmt.Errorf("Claude frame exceeded %d-byte decode limit", maxLine)
	} else if err := json.Unmarshal(line, &f); err != nil {
		// Keep the native frame even when a typed projection is unavailable.
		if f.Type == "" {
			f = prefixMetadata(line)
		}
		decodeErr = fmt.Errorf("could not decode Claude frame: %w", err)
	}
	if decodeErr == nil && f.Parent == "" && f.SessionID != "" {
		s.nativeID = f.SessionID
	}
	s.native(f, line, tooLarge)
	if decodeErr != nil {
		s.control(f.Parent, &pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_WARNING, Message: decodeErr.Error()})
		if f.Type == "control_request" {
			if f.RequestID == "" {
				return decodeErr
			}
			return s.sendInteractionResponse(context.Background(), f.RequestID, nil, "could not decode Claude control request")
		}
		return nil
	}
	if f.Parent != "" {
		s.linkSubagent(f.Parent, f.Parent)
	}
	if f.Parent == "" && f.SessionID != "" && !s.opened && (f.Type != "result" || !f.IsError) {
		s.openSession()
	}
	switch f.Type {
	case "assistant":
		if f.Parent == "" && f.Error != "" {
			s.lastFailure = s.failure(f.Error, pb.FailureCode_FAILURE_CODE_INTERNAL)
		}
		s.projectMessage(f, false)
	case "user":
		s.projectMessage(f, true)
	case "stream_event":
		s.projectPartial(f)
	case "result":
		return s.handleResult(f)
	case "control_request":
		return s.handleInteraction(f)
	case "control_cancel_request":
		s.resolveInteraction(f.RequestID, "Claude cancelled the interaction")
	case "control_response":
		switch {
		case f.Response.RequestID == initializeID && f.Response.Subtype == "success":
			s.openSession()
		case f.Response.RequestID == initializeID && f.Response.Subtype == "error":
			s.lastFailure = s.failure(f.Response.Error, pb.FailureCode_FAILURE_CODE_INTERNAL)
			return fmt.Errorf("Claude rejected stream initialization")
		case s.interruptID != "" && f.Response.RequestID == s.interruptID && f.Response.Subtype == "error":
			if s.replacement != nil {
				s.replacement.done <- fmt.Errorf("Claude rejected interrupt: %s", s.scrubDiagnostic(f.Response.Error))
				s.replacement = nil
			}
			s.interruptID = ""
			s.control("", &pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_WARNING, Message: f.Response.Error})
		}
	}
	return nil
}

func (s *session) openSession() {
	if !s.opened {
		s.opened = true
		s.control("", &pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_SESSION_OPENED})
	}
}

func (s *session) native(f frame, line []byte, tooLarge bool) {
	raw := strings.ToValidUTF8(string(line[:min(len(line), maxRawFrame)]), "")
	rec := s.envelope(f.Parent)
	rec.Payload = &pb.RecordEnvelope_NativeFrame{NativeFrame: &pb.NativeFrame{
		ProtocolFamily: pb.ProtocolFamily_PROTOCOL_FAMILY_CLAUDE, Direction: pb.FrameDirection_FRAME_DIRECTION_INBOUND,
		FrameType: f.Type, RawJson: raw, Truncated: tooLarge || len(line) > maxRawFrame || len(raw) != len(line),
	}}
	s.emit(rec)
}

func prefixMetadata(line []byte) (f frame) {
	dec := json.NewDecoder(bytes.NewReader(line))
	if delim, err := dec.Token(); err != nil || delim != json.Delim('{') {
		return f
	}
	for dec.More() {
		key, err := dec.Token()
		if err != nil {
			break
		}
		var value json.RawMessage
		if err := dec.Decode(&value); err != nil {
			break
		}
		switch key {
		case "type":
			_ = json.Unmarshal(value, &f.Type)
		case "parent_tool_use_id":
			_ = json.Unmarshal(value, &f.Parent)
		case "request_id":
			_ = json.Unmarshal(value, &f.RequestID)
		}
	}
	return f
}

func (s *session) handleResult(f frame) error {
	s.control(f.Parent, &pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_USAGE_REPORTED, Usage: &pb.UsageMetrics{
		InputTokens: f.Usage.Input, OutputTokens: f.Usage.Output, CacheReadTokens: f.Usage.CacheRead,
		CacheWriteTokens: f.Usage.CacheCreation, EstimatedCostUsd: f.TotalCost,
	}})
	ended := &pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, RunState: pb.RunState_RUN_STATE_SUCCEEDED}
	evidence := strings.TrimSpace(strings.Join(append([]string{f.Error}, f.Errors...), "\n"))
	if f.IsError || strings.HasPrefix(f.Subtype, "error") || evidence != "" {
		ended.RunState = pb.RunState_RUN_STATE_FAILED
		ended.Failure = s.failure(strings.TrimSpace(strings.Join([]string{f.Subtype, evidence, f.Result}, "\n")),
			pb.FailureCode_FAILURE_CODE_INTERNAL)
		if ended.Failure.GetCode() == pb.FailureCode_FAILURE_CODE_INTERNAL && f.Parent == "" && s.lastFailure != nil {
			ended.Failure = s.lastFailure
		}
	}
	if f.Parent != "" {
		s.control(f.Parent, ended)
		return nil
	}
	if s.active != nil {
		ended.InputId, ended.CommandId, ended.Sender = s.active.id, s.active.commandID, s.active.sender
	}
	s.lastState, s.lastFailure = ended.RunState, ended.Failure
	s.busy.Store(false)
	s.control("", ended)
	s.finishInteractionRequests("Claude turn ended")
	s.turnID, s.active = "", nil
	s.projection.resetTurn()
	return s.startNextTurn()
}

func classifyFailure(evidence string, resuming bool, fallback pb.FailureCode) *pb.FailureDetail {
	lower := strings.ToLower(evidence)
	code := fallback
	switch {
	case resuming && containsAny(lower, "no conversation found", "session not found", "invalid session id",
		"cannot resume", "could not resume", "failed to resume", "resume rejected", "error_resume_rejected"):
		code = pb.FailureCode_FAILURE_CODE_RESUME_REJECTED
	case containsAny(lower, "authentication_error", "authentication_failed", "authentication failed", "not logged in",
		"unauthorized", "invalid api key", "invalid x-api-key", "token expired", "oauth token has expired", "api error: 401", "please run /login"):
		code = pb.FailureCode_FAILURE_CODE_AUTH_EXPIRED
	case containsAny(lower, "rate_limit", "rate limit", "usage limit", "api error: 429", "too many requests"):
		code = pb.FailureCode_FAILURE_CODE_RATE_LIMITED
	}
	msg := evidence
	if msg == "" {
		msg = "Claude subprocess ended without finishing the protocol"
	}
	return &pb.FailureDetail{Code: code, Evidence: evidence, Message: msg, Retryable: code == pb.FailureCode_FAILURE_CODE_RATE_LIMITED}
}

// The kernel's text scrubber handles the native frame. Structured failure
// details and interaction prompts also need the subprocess credentials removed.
var diagnosticToken = regexp.MustCompile(`(?i)\bBearer\s+[A-Za-z0-9._~+/=-]+|\bsk-[A-Za-z0-9_-]{16,}`)

func diagnosticSecrets(spec *pb.RunSpec) *strings.Replacer {
	var secrets []string
	for _, secret := range spec.GetRunCredentials() {
		if secret != "" {
			secrets = append(secrets, secret)
		}
	}
	for _, server := range spec.GetMcpServers() {
		if secret := server.GetBearerToken(); secret != "" {
			secrets = append(secrets, secret)
		}
	}
	slices.SortFunc(secrets, func(a, b string) int { return len(b) - len(a) })
	var pairs []string
	for _, secret := range secrets {
		pairs = append(pairs, secret, "[REDACTED]")
	}
	return strings.NewReplacer(pairs...)
}

func (s *session) scrubDiagnostic(value string) string {
	return s.diagnosticSecrets.Replace(diagnosticToken.ReplaceAllString(value, "[REDACTED]"))
}

func (s *session) failure(evidence string, fallback pb.FailureCode) *pb.FailureDetail {
	failure := classifyFailure(evidence, s.resuming, fallback)
	failure.Message = s.scrubDiagnostic(failure.Message)
	failure.Evidence = s.scrubDiagnostic(failure.Evidence)
	return failure
}

func containsAny(s string, parts ...string) bool {
	for _, part := range parts {
		if strings.Contains(s, part) {
			return true
		}
	}
	return false
}
