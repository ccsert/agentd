package cursor

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"unicode/utf8"

	"agentd.dev/agentd/internal/runtimes"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const maxFrameBytes = 16 * 1024 * 1024

type frame struct {
	Type        string          `json:"type"`
	Subtype     string          `json:"subtype"`
	SessionID   string          `json:"session_id"`
	Model       string          `json:"model"`
	Provider    string          `json:"provider"`
	HTTPStatus  int             `json:"http_status"`
	StatusCode  int             `json:"statusCode"`
	ErrorType   string          `json:"error_type"`
	RequestID   string          `json:"request_id"`
	RetryAfter  int             `json:"retry_after_seconds"`
	CallID      string          `json:"call_id"`
	ModelCallID string          `json:"model_call_id"`
	TimestampMS *int64          `json:"timestamp_ms"`
	Text        string          `json:"text"`
	Delta       string          `json:"delta"`
	ToolCall    json.RawMessage `json:"tool_call"`
	Result      json.RawMessage `json:"result"`
	Error       json.RawMessage `json:"error"`
	IsError     bool            `json:"is_error"`
	Usage       *usage          `json:"usage"`
	Message     json.RawMessage `json:"message"`
}

type assistantMessage struct {
	Content []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	} `json:"content"`
}

type usage struct {
	Input         *int64   `json:"inputTokens"`
	Output        *int64   `json:"outputTokens"`
	CacheRead     *int64   `json:"cacheReadTokens"`
	CacheWrite    *int64   `json:"cacheWriteTokens"`
	Cost          *float64 `json:"estimatedCostUsd"`
	Reasoning     *int64   `json:"reasoningTokens"`
	ContextWindow *int64   `json:"contextWindowTokens"`
	ContextUsed   *int64   `json:"contextUsedTokens"`
	// Some result producers use snake_case instead.
	InputSnake      *int64 `json:"input_tokens"`
	OutputSnake     *int64 `json:"output_tokens"`
	CacheReadSnake  *int64 `json:"cache_read_tokens"`
	CacheWriteSnake *int64 `json:"cache_write_tokens"`
}

type toolPayload struct {
	Name      string          `json:"name"`
	Args      json.RawMessage `json:"args"`
	Arguments json.RawMessage `json:"arguments"`
	Result    json.RawMessage `json:"result"`
	IsError   bool            `json:"is_error"`
}

func (s *session) readTurn(t *turn, stdout io.Reader) error {
	s.semantic(t, &pb.SemanticEvent{
		Kind: pb.SemanticEventKind_SEMANTIC_EVENT_KIND_USER_INPUT, Text: t.input.content,
		Sender: t.input.sender, Attributes: map[string]string{"input_id": t.input.id},
	})
	s.control(t, t.event(pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED))
	scanner := bufio.NewScanner(stdout)
	scanner.Buffer(make([]byte, 64*1024), maxFrameBytes)
	scanner.Split(splitFrame)
	for scanner.Scan() {
		raw := scanner.Bytes()
		if !utf8.Valid(raw) {
			return errors.New("Cursor emitted a non-UTF-8 stdout frame")
		}
		if len(bytes.TrimSpace(raw)) == 0 {
			continue
		}
		var f frame
		err := json.Unmarshal(raw, &f)
		if err == nil && ((f.Type == "system" && f.Subtype == "init") || f.Type == "result") && f.SessionID != "" {
			s.mu.Lock()
			s.handle = f.SessionID
			s.mu.Unlock()
		}
		record := s.envelope(t)
		record.Payload = &pb.RecordEnvelope_NativeFrame{NativeFrame: &pb.NativeFrame{
			ProtocolFamily: pb.ProtocolFamily_PROTOCOL_FAMILY_CURSOR,
			Direction:      pb.FrameDirection_FRAME_DIRECTION_INBOUND,
			FrameType:      f.Type, RawJson: string(raw),
		}}
		if !s.emit(record, t.stop) {
			return nil
		}
		if err != nil {
			continue
		}
		s.project(t, f)
	}
	return scanner.Err()
}

// The newline is the NDJSON delimiter. Preserve the rest of each line,
// including any surrounding whitespace and CR.
func splitFrame(data []byte, atEOF bool) (int, []byte, error) {
	if i := bytes.IndexByte(data, '\n'); i >= 0 {
		return i + 1, data[:i], nil
	}
	if atEOF && len(data) > 0 {
		return len(data), data, nil
	}
	return 0, nil, nil
}

func (s *session) project(t *turn, f frame) {
	switch f.Type {
	case "system":
		if f.Model != "" {
			t.reportedModel = f.Model
		}
		if f.Subtype == "init" && !s.opened {
			s.opened = true
			event := t.event(pb.ControlEventKind_CONTROL_EVENT_KIND_SESSION_OPENED)
			event.Capabilities, event.Message = capabilities(), f.Model
			s.control(t, event)
		}
	case "thinking":
		if f.Subtype == "delta" && f.Text != "" {
			s.semantic(t, &pb.SemanticEvent{Kind: pb.SemanticEventKind_SEMANTIC_EVENT_KIND_REASONING_DELTA, Text: f.Text})
		}
	case "assistant":
		if text := t.assistantText(f); text != "" {
			s.assistant(t, text)
		}
	case "tool_call":
		if event := f.toolEvent(); event != nil {
			s.semantic(t, event)
		}
	case "error":
		t.streamError = cursorFailure(f)
	case "result":
		if t.result == nil {
			t.result = &f
			if !t.streamedText && !t.snapshotText && f.Subtype == "success" && !f.IsError {
				var text string
				if json.Unmarshal(f.Result, &text) == nil && text != "" {
					s.assistant(t, text)
				}
			}
		}
	}
}

func (t *turn) assistantText(f frame) string {
	text := f.Delta
	if text == "" {
		text = f.Text
	}
	if text == "" {
		var message assistantMessage
		_ = json.Unmarshal(f.Message, &message)
		var content strings.Builder
		for _, part := range message.Content {
			if part.Type == "text" {
				content.WriteString(part.Text)
			}
		}
		text = content.String()
	}
	if text == "" {
		return ""
	}
	// Timestamped chunks without a model call ID are live deltas. Cursor
	// flushes buffered text before tools and again at the end of a turn.
	if f.Delta != "" || f.Subtype == "delta" || (f.TimestampMS != nil && f.ModelCallID == "") {
		t.streamedText = true
		return text
	}
	if t.streamedText || t.snapshotText && (f.Subtype == "final" || f.ModelCallID != "") {
		return ""
	}
	t.snapshotText = true
	return text
}

func (s *session) assistant(t *turn, text string) {
	s.semantic(t, &pb.SemanticEvent{Kind: pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA, Text: text})
}

func (f frame) toolEvent() *pb.SemanticEvent {
	event := &pb.SemanticEvent{ToolCallId: f.CallID}
	switch f.Subtype {
	case "started":
		event.Kind = pb.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_STARTED
	case "completed":
		event.Kind = pb.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_COMPLETED
	default:
		return nil
	}

	var tool toolPayload
	_ = json.Unmarshal(f.ToolCall, &tool)
	if tool.Name == "" {
		// Cursor normally wraps the payload in a named variant such as
		// readToolCall. Retain the variant name for consumers.
		var variants map[string]json.RawMessage
		if json.Unmarshal(f.ToolCall, &variants) == nil {
			for name, value := range variants {
				if strings.HasSuffix(name, "ToolCall") && json.Unmarshal(value, &tool) == nil {
					if tool.Name == "" {
						tool.Name = name
					}
					break
				}
			}
		}
	}
	event.ToolName = tool.Name
	args := tool.Args
	if len(args) == 0 {
		args = tool.Arguments
	}
	if f.Subtype == "started" {
		event.ArgumentsJson = string(args)
	} else {
		result := tool.Result
		if len(result) == 0 {
			result = f.Result
		}
		event.ResultJson = string(result)
		event.IsError = f.IsError || tool.IsError || toolResultFailed(result)
	}
	return event
}

func toolResultFailed(raw json.RawMessage) bool {
	var result struct {
		Error   json.RawMessage `json:"error"`
		Success json.RawMessage `json:"success"`
		IsError bool            `json:"is_error"`
	}
	if json.Unmarshal(raw, &result) != nil {
		return false
	}
	return result.IsError || string(result.Success) == "false" ||
		(len(result.Error) != 0 && string(result.Error) != "null" && string(result.Error) != "false")
}

func (s *session) completeTurn(t *turn, state pb.RunState, failure *pb.FailureDetail) {
	if t.result != nil && t.result.Usage != nil && *t.result.Usage != (usage{}) {
		s.recordUsage(t)
	}
	event := t.event(pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED)
	event.RunState, event.Failure = state, failure
	s.control(t, event)
}

func usageCount(value, alias *int64) int64 {
	if alias != nil {
		return *alias
	}
	return runtimes.Value(value)
}

func (t *turn) event(kind pb.ControlEventKind) *pb.ControlEvent {
	return &pb.ControlEvent{Kind: kind, InputId: t.input.id, CommandId: t.input.commandID, Sender: t.input.sender}
}

func (s *session) envelope(t *turn) *pb.RecordEnvelope {
	s.seq++
	record := &pb.RecordEnvelope{
		StreamId: s.streamID, RunId: s.runID, SessionId: s.sessionID, NativeSessionId: s.NativeSessionHandle(),
		Seq: s.seq, ObservedAt: timestamppb.Now(),
	}
	if t != nil {
		record.TurnId = t.id
	}
	return record
}

func (s *session) control(t *turn, event *pb.ControlEvent) {
	record := s.envelope(t)
	record.Payload = &pb.RecordEnvelope_ControlEvent{ControlEvent: event}
	var stop <-chan struct{}
	if t != nil && event.Kind != pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED &&
		event.Kind != pb.ControlEventKind_CONTROL_EVENT_KIND_USAGE_REPORTED {
		stop = t.stop
	}
	s.emit(record, stop)
}

func (s *session) semantic(t *turn, event *pb.SemanticEvent) {
	record := s.envelope(t)
	record.Payload = &pb.RecordEnvelope_SemanticEvent{SemanticEvent: event}
	s.emit(record, t.stop)
}

func (s *session) emit(record *pb.RecordEnvelope, turnStop <-chan struct{}) bool {
	select {
	case s.events <- record:
		return true
	default:
	}
	select {
	case s.events <- record:
		return true
	case <-turnStop:
	case <-s.stopping:
	}
	s.seq--
	return false
}

func cursorFailure(f frame) *pb.FailureDetail {
	return runtimes.UpstreamFailure(spi.UpstreamFailureInput{
		HTTPStatus: max(f.HTTPStatus, f.StatusCode), ErrorType: f.ErrorType, RequestID: f.RequestID,
		RetryAfterSeconds: f.RetryAfter, Evidence: f.Text,
	}, f.Error, f.Message, f.Result)
}

func (s *session) recordUsage(t *turn) {
	r := t.result
	model, provider := r.Model, r.Provider
	if model == "" {
		model = t.reportedModel
	}
	if model == "" {
		model = s.model
	}
	if provider == "" {
		provider = s.providerID
	}
	if s.usage == nil {
		s.usage = &pb.UsageMetrics{
			Source: pb.UsageSource_USAGE_SOURCE_RUNTIME_REPORTED, Scope: pb.UsageScope_USAGE_SCOPE_CUMULATIVE,
			Complete: true, ModelId: model, ProviderId: provider,
		}
	} else {
		if s.usage.ModelId != model {
			s.usage.ModelId = ""
		}
		if s.usage.ProviderId != provider {
			s.usage.ProviderId = ""
		}
	}
	u := r.Usage
	s.usage.InputTokens += usageCount(u.Input, u.InputSnake)
	s.usage.OutputTokens += usageCount(u.Output, u.OutputSnake)
	s.usage.CacheReadTokens += usageCount(u.CacheRead, u.CacheReadSnake)
	s.usage.CacheWriteTokens += usageCount(u.CacheWrite, u.CacheWriteSnake)
	s.usage.ReasoningTokens += runtimes.Value(u.Reasoning)
	s.usage.EstimatedCostUsd += runtimes.Value(u.Cost)
	s.usage.ContextWindowTokens = runtimes.Value(u.ContextWindow)
	s.usage.ContextUsedTokens = runtimes.Value(u.ContextUsed)
	event := t.event(pb.ControlEventKind_CONTROL_EVENT_KIND_USAGE_REPORTED)
	event.Usage = proto.CloneOf(s.usage)
	s.control(t, event)
}
