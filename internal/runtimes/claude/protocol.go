package claude

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"agentd.dev/agentd/internal/runtimes"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/google/uuid"
)

const (
	initializeID = "agentd-initialize"
	maxRawFrame  = 128 * 1024
	maxLine      = 8 * 1024 * 1024
)

type frame struct {
	UUID              string `json:"uuid"`
	Type, Subtype     string
	SessionID         string `json:"session_id"`
	Parent            string `json:"parent_tool_use_id"`
	Message           message
	Event             partialEvent
	RequestID         string `json:"request_id"`
	Request           controlRequest
	Response          controlReply
	IsError           bool `json:"is_error"`
	Error             json.RawMessage
	Errors            []json.RawMessage
	Result            string
	Model             string
	Usage             *usage
	ModelUsage        map[string]modelUsage `json:"modelUsage"`
	TotalCost         *float64              `json:"total_cost_usd"`
	HTTPStatus        int                   `json:"http_status"`
	StatusCode        int                   `json:"status_code"`
	RequestUpstreamID string                `json:"upstream_request_id"`
	RetryAfter        int                   `json:"retry_after_seconds"`
	ErrorType         string                `json:"error_type"`
}

type controlReply struct {
	Subtype   string
	RequestID string `json:"request_id"`
	Error     string
	Payload   json.RawMessage `json:"response"`
}

type message struct {
	ID      string
	Model   string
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
	if s.authStopped {
		return nil
	}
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
	if s.parked {
		if f.Type == "control_request" && f.RequestID != "" {
			return s.deny(context.Background(), f.RequestID, "Claude interaction is outside an active run")
		}
		return nil
	}
	if decodeErr == nil && f.Parent == "" && f.SessionID != "" {
		s.nativeID = f.SessionID
	}
	// Startup readbacks can contain full config (including MCP credentials).
	// Consume them inside the handshake and never publish their native frames.
	if s.verifying {
		if decodeErr != nil {
			return errors.New("invalid Claude frame during MCP policy verification")
		}
		if f.Type == "control_request" && f.RequestID != "" {
			return s.deny(context.Background(), f.RequestID, "Claude MCP policy verification is in progress")
		}
		if f.Type == "control_response" && s.startup != nil && f.Response.RequestID == s.startup.id {
			s.startup.reply <- f.Response
			s.startup = nil
		}
		return nil
	}
	if f.Type == "control_response" && (f.Response.RequestID == settingsID || strings.HasPrefix(f.Response.RequestID, mcpStatusIDPrefix)) {
		return nil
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
		if f.Parent == "" && f.Message.Model != "" {
			s.modelID = f.Message.Model
		}
		if f.Parent == "" {
			s.projection.lastAssistantUUID = f.UUID
			if runtimes.DiagnosticText(f.Error) != "" {
				if s.observeFailure(s.frameFailure(f)) {
					return nil
				}
			} else {
				s.authRetries = 0
			}
		}
		s.projectMessage(f, false)
	case "error":
		failure := s.frameFailure(f)
		if f.Parent == "" && s.observeFailure(failure) {
			return nil
		}
		s.control(f.Parent, &pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_WARNING, Failure: failure})
	case "system":
		if f.Parent == "" {
			if f.Model != "" {
				s.modelID = f.Model
			}
			if f.Subtype == "api_retry" && s.active != nil {
				s.observeFailure(s.frameFailure(f))
			}
		}
	case "user":
		s.projectMessage(f, true)
	case "stream_event":
		if f.Parent == "" && (f.Event.Type == "content_block_start" || f.Event.Type == "content_block_delta") {
			s.authRetries = 0
		}
		s.projectPartial(f)
	case "result":
		return s.handleResult(f)
	case "control_request":
		return s.handleInteraction(f)
	case "control_cancel_request":
		// Old frames may omit the parent. An explicit mismatch is a late
		// cancellation for a different child that used the same request ID.
		pending := s.interactions[f.RequestID]
		if f.Parent == "" || pending.parent == "" || f.Parent == pending.parent {
			s.resolveInteraction(f.RequestID, "Claude cancelled the interaction")
		}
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
	if usage := s.reportedUsage(f); usage != nil {
		s.control(f.Parent, &pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_USAGE_REPORTED, Usage: usage})
	}
	ended := &pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, RunState: pb.RunState_RUN_STATE_SUCCEEDED}
	if f.IsError || strings.HasPrefix(f.Subtype, "error") || runtimes.DiagnosticText(f.Error) != "" || len(f.Errors) != 0 {
		ended.RunState = pb.RunState_RUN_STATE_FAILED
		ended.Failure = s.frameFailure(f)
		if f.Parent == "" {
			ended.Failure = runtimes.WithUpstreamDetails(ended.Failure, s.lastFailure)
			ended.Failure = runtimes.WithUpstreamDetails(ended.Failure, s.diagnostics.Failure(s.stderr.Failure(pb.FailureCode_FAILURE_CODE_INTERNAL)))
			if ended.Failure.GetCode() == pb.FailureCode_FAILURE_CODE_INTERNAL && s.lastFailure != nil && !runtimes.UpstreamObserved(ended.Failure) {
				ended.Failure = s.lastFailure
			}
		}
	}
	if f.Parent != "" {
		// A child may finish without a control_cancel_request. Retire its
		// questions before publishing the child result, leaving siblings live.
		for _, id := range s.interactionIDs() {
			if s.interactions[id].parent == f.Parent {
				s.resolveInteraction(id, "Claude child turn ended")
			}
		}
		s.control(f.Parent, ended)
		return nil
	}
	// Result UUIDs identify transport messages rather than resumable
	// assistant transcript entries. Keep only a confirmed root assistant UUID.
	if anchor := s.projection.lastAssistantUUID; ended.RunState == pb.RunState_RUN_STATE_SUCCEEDED && len(anchor) == 36 && uuid.Validate(anchor) == nil {
		ended.ForkAnchor = anchor
	}
	return s.endTurn(ended)
}

// observeFailure runs under mu in the stdout reader. The supervisor owns
// termination and reaping, so the reader must never wait in Close.
func (s *session) observeFailure(failure *pb.FailureDetail) bool {
	s.lastFailure = failure
	status := failure.GetHttpStatus()
	if s.active == nil || s.isStopping() || failure.GetRetryable() || (status != 0 && status != 401) ||
		failure.GetCode() != pb.FailureCode_FAILURE_CODE_AUTH_EXPIRED {
		s.authRetries = 0
		return false
	}
	s.authRetries++
	if s.authRetries < 2 {
		return false
	}
	s.authStopped = true
	_ = s.endTurn(&pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED,
		RunState: pb.RunState_RUN_STATE_FAILED, Failure: failure})
	return true
}

func (s *session) endTurn(ended *pb.ControlEvent) error {
	if s.active != nil {
		ended.InputId, ended.CommandId, ended.Sender = s.active.id, s.active.commandID, s.active.sender
	}
	s.lastState, s.lastFailure = ended.RunState, ended.Failure
	s.busy.Store(false)
	if s.authStopped {
		s.requestClose(true)
		s.terminal(ended)
	} else {
		s.control("", ended)
	}
	s.finishInteractionRequests("Claude turn ended")
	s.turnID, s.active = "", nil
	s.projection.resetTurn()
	return s.startNextTurn()
}

func (s *session) frameFailure(f frame) *pb.FailureDetail {
	frames := append([]json.RawMessage{f.Error}, f.Errors...)
	var evidence []string
	if f.Subtype != "" && f.Subtype != "success" {
		evidence = append(evidence, f.Subtype)
	}
	for _, raw := range frames {
		if text := runtimes.DiagnosticText(raw); text != "" {
			evidence = append(evidence, text)
		}
	}
	if f.Result != "" {
		evidence = append(evidence, f.Result)
	}
	errorType := f.ErrorType
	status := max(f.HTTPStatus, f.StatusCode)
	if errorType == "" && runtimes.DiagnosticText(f.Error) == "authentication_failed" {
		errorType = "authentication_error"
		// api_retry reports the CLI's authentication marker without an HTTP status.
		if status == 0 && f.Subtype == "api_retry" {
			status = 401
		}
	}
	in := spi.UpstreamFailureInput{
		HTTPStatus: status, RequestID: f.RequestUpstreamID, RetryAfterSeconds: f.RetryAfter,
		ErrorType: errorType, Evidence: strings.TrimSpace(strings.Join(evidence, "\n")),
		FallbackCode: pb.FailureCode_FAILURE_CODE_INTERNAL,
	}
	return s.classifyFailure(in, frames...)
}

func (s *session) classifyFailure(in spi.UpstreamFailureInput, frames ...json.RawMessage) *pb.FailureDetail {
	failure := runtimes.UpstreamFailure(in, frames...)
	text := failure.Message + "\n" + failure.Evidence
	for _, raw := range frames {
		text += "\n" + runtimes.DiagnosticText(raw)
	}
	if s.resuming && containsAny(strings.ToLower(text), "no conversation found", "session not found", "invalid session id",
		"cannot resume", "could not resume", "failed to resume", "resume rejected", "error_resume_rejected") {
		failure.Code = pb.FailureCode_FAILURE_CODE_RESUME_REJECTED
		failure.Retryable = false
	}
	return s.diagnostics.Failure(failure)
}

func (s *session) scrubDiagnostic(value string) string {
	return s.diagnostics.Text(value)
}

func (s *session) failure(evidence string, fallback pb.FailureCode) *pb.FailureDetail {
	in := spi.UpstreamFailureInput{Evidence: evidence, FallbackCode: fallback}
	if evidence == "" {
		in.Message = "Claude subprocess ended without finishing the protocol"
	}
	return s.classifyFailure(in)
}

func containsAny(s string, parts ...string) bool {
	for _, part := range parts {
		if strings.Contains(s, part) {
			return true
		}
	}
	return false
}
