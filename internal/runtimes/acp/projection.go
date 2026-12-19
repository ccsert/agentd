package acp

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"unicode/utf8"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	acpsdk "github.com/coder/acp-go-sdk"
)

const maxNativeFrameBytes = 64 * 1024

type toolKey struct {
	session acpsdk.SessionId
	id      acpsdk.ToolCallId
}

type toolState struct {
	ended     bool
	inputHash [sha256.Size]byte
	name      string
	output    json.RawMessage
}

type toolUpdate struct {
	key     toolKey
	status  acpsdk.ToolCallStatus
	name    string
	title   string
	input   json.RawMessage
	output  json.RawMessage
	content []acpsdk.ToolCallContent
}

func (s *acpSession) SessionUpdate(ctx context.Context, params acpsdk.SessionNotification) error {
	raw, err := json.Marshal(params)
	if err != nil {
		return err
	}
	if err := s.receiveUpdate(ctx, raw, false); err != nil {
		return err
	}
	return nil
}

// Decode the union with the SDK, but keep the actual wire payload for replay.
// The SDK normalizes unknown enum variants (including "cancelled") away.
func (s *acpSession) receiveUpdate(ctx context.Context, raw json.RawMessage, child bool) *acpsdk.RequestError {
	var params acpsdk.SessionNotification
	var envelope struct {
		childNotification
		Update struct {
			Meta   acpsdk.Meta     `json:"_meta"`
			Status json.RawMessage `json:"status"`
		} `json:"update"`
	}
	if json.Unmarshal(raw, &params) != nil || params.Validate() != nil || json.Unmarshal(raw, &envelope) != nil {
		return acpsdk.NewInvalidParams("invalid session notification")
	}
	tags := readSessionTags(params.Meta, envelope.Update.Meta)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.parked {
		return nil
	}
	s.notificationEnd = ctx.Done()
	if child {
		return s.receiveChildLocked(envelope.childNotification, params.Update, tags, raw, envelope.Update.Status)
	}
	if s.nativeID == "" {
		s.nativeID = params.SessionId
	}
	u := params.Update
	announcesChild := u.ToolCall != nil || u.ToolCallUpdate != nil || u.SubagentUpdate != nil
	nativeID := s.updateSessionLocked(params.SessionId, tags, !announcesChild)
	path := s.agentPathLocked(nativeID)
	if len(path) == 0 && (!announcesChild || tags.ChildSessionID == "") {
		path = tags.AgentPath
	}
	s.nativeUpdateLocked(nativeID, path, acpsdk.ClientMethodSessionUpdate, raw)
	if tags.forwardedID != "" && s.children[nativeID].background {
		return nil
	}
	if nativeID == s.nativeID && len(path) == 0 && (u.AgentMessageChunk != nil || u.ToolCall != nil) {
		s.preview.clear()
	}
	s.projectUpdateLocked(nativeID, path, tags, u, envelope.Update.Status)
	return nil
}

func (s *acpSession) nativeUpdateLocked(id acpsdk.SessionId, path []string, method string, raw json.RawMessage) {
	frame := &agentdv1.NativeFrame{
		ProtocolFamily: agentdv1.ProtocolFamily_PROTOCOL_FAMILY_ACP,
		Direction:      agentdv1.FrameDirection_FRAME_DIRECTION_INBOUND,
		FrameType:      method,
	}
	if len(raw) > maxNativeFrameBytes {
		frame.Truncated = true
		end := maxNativeFrameBytes
		for !utf8.RuneStart(raw[end]) {
			end--
		}
		raw = raw[:end]
	}
	frame.RawJson = string(raw)
	s.recordLocked(&agentdv1.RecordEnvelope{NativeSessionId: string(id), AgentPath: path, Payload: &agentdv1.RecordEnvelope_NativeFrame{NativeFrame: frame}})
}

func toolStatus(status acpsdk.ToolCallStatus, raw json.RawMessage) acpsdk.ToolCallStatus {
	if status == "" && string(raw) == `"cancelled"` {
		return "cancelled"
	}
	return status
}

func (s *acpSession) projectUpdateLocked(nativeID acpsdk.SessionId, path []string, tags sessionTags, u acpsdk.SessionUpdate, rawStatus json.RawMessage) {
	switch {
	case u.AgentMessageChunk != nil && u.AgentMessageChunk.Content.Text != nil:
		s.semanticLocked(nativeID, path, &agentdv1.SemanticEvent{
			Kind: agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA,
			Text: u.AgentMessageChunk.Content.Text.Text,
		})
	case u.AgentThoughtChunk != nil && u.AgentThoughtChunk.Content.Text != nil:
		s.semanticLocked(nativeID, path, &agentdv1.SemanticEvent{
			Kind: agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_REASONING_DELTA,
			Text: u.AgentThoughtChunk.Content.Text.Text,
		})
	case u.ToolCall != nil:
		t := u.ToolCall
		s.projectToolLocked(path, tags, toolUpdate{
			key: toolKey{nativeID, t.ToolCallId}, name: value(t.Name), title: t.Title, status: toolStatus(t.Status, rawStatus),
			input: t.RawInput, output: t.RawOutput, content: t.Content,
		}, true)
	case u.ToolCallUpdate != nil:
		t := u.ToolCallUpdate
		s.projectToolLocked(path, tags, toolUpdate{
			key: toolKey{nativeID, t.ToolCallId}, name: value(t.Name.Ptr()), title: value(t.Title.Ptr()), status: toolStatus(value(t.Status.Ptr()), rawStatus),
			input: value(t.RawInput.Ptr()), output: value(t.RawOutput.Ptr()), content: value(t.Content.Ptr()),
		}, false)
	case u.UsageUpdate != nil:
		s.reportContextUsageLocked(nativeID, path, u.UsageUpdate)
	case u.SubagentUpdate != nil:
		s.linkChildLocked(u.SubagentUpdate.SessionId, nativeID, tags.ParentToolCallID, nil)
	default:
		if tags.ChildSessionID != "" {
			s.linkChildLocked(tags.ChildSessionID, nativeID, tags.ParentToolCallID, nil)
		}
	}
}

func (s *acpSession) projectToolLocked(path []string, tags sessionTags, update toolUpdate, started bool) {
	state := s.tools[update.key]
	if state.ended {
		return
	}
	if len(update.input) > 0 {
		hash := sha256.Sum256(update.input)
		if state.inputHash == hash {
			update.input = nil
		}
		state.inputHash = hash
	}
	switch {
	case update.name != "":
		state.name = update.name
	case state.name == "":
		state.name = update.title
	}
	nativeID := update.key.session
	toolID := string(update.key.id)
	result := update.output
	if len(result) == 0 && len(update.content) != 0 {
		result, _ = json.Marshal(update.content)
	}
	if len(result) != 0 {
		state.output = result
	}
	event := &agentdv1.SemanticEvent{
		Kind:          agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_DELTA,
		ToolCallId:    toolID,
		ToolName:      state.name,
		ArgumentsJson: string(update.input),
		ResultJson:    string(result),
	}
	if started {
		event.Kind = agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_STARTED
		s.semanticLocked(nativeID, path, event)
	}

	child := tags.ChildSessionID
	if child == nativeID {
		child = ""
	}
	if child != "" {
		s.linkChildLocked(child, nativeID, first(tags.ParentToolCallID, toolID), tags.AgentPath)
	}
	for index, raw := range []json.RawMessage{update.input, update.output} {
		child := toolChild(raw, state.name == "task" || (index == 1 && s.openCodeChildren && state.name == "subagent"))
		if child.ChildSessionID != "" {
			s.linkChildLocked(child.ChildSessionID, first(child.ParentSessionID, nativeID), first(child.ParentToolCallID, toolID), child.AgentPath)
		}
	}
	for _, item := range update.content {
		if item.Session != nil {
			s.linkChildLocked(item.Session.SessionId, nativeID, toolID, nil)
		}
	}

	switch update.status {
	case acpsdk.ToolCallStatusCompleted, acpsdk.ToolCallStatusFailed, "cancelled":
		end := &agentdv1.SemanticEvent{
			Kind:       agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_COMPLETED,
			ToolCallId: toolID,
			ToolName:   state.name,
			ResultJson: string(state.output),
			IsError:    update.status != acpsdk.ToolCallStatusCompleted,
		}
		if !started {
			end.ArgumentsJson = event.ArgumentsJson
		}
		if update.status == "cancelled" {
			end.Attributes = map[string]string{"status": "cancelled"}
		}
		s.semanticLocked(nativeID, path, end)
		s.tools[update.key] = toolState{ended: true}
		return
	}
	s.tools[update.key] = state
	if !started {
		s.semanticLocked(nativeID, path, event)
	}
}

func (s *acpSession) semanticLocked(id acpsdk.SessionId, path []string, event *agentdv1.SemanticEvent) {
	s.recordLocked(&agentdv1.RecordEnvelope{
		NativeSessionId: string(id),
		AgentPath:       path,
		Payload:         &agentdv1.RecordEnvelope_SemanticEvent{SemanticEvent: event},
	})
}

func value[T any](v *T) T {
	if v == nil {
		var zero T
		return zero
	}
	return *v
}

func first[T comparable](values ...T) T {
	var zero T
	for _, v := range values {
		if v != zero {
			return v
		}
	}
	return zero
}
