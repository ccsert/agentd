package acp

import (
	"context"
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
	name   string
	output json.RawMessage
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
	// SessionUpdate is an SDK union. Read the selected variant's _meta for
	// both known projections and native-only updates such as session info.
	var envelope struct {
		Update struct {
			Meta acpsdk.Meta `json:"_meta"`
		} `json:"update"`
	}
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return err
	}
	tags := readSessionTags(params.Meta, envelope.Update.Meta)
	u := params.Update

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.parked {
		return nil
	}
	s.notificationEnd = ctx.Done()
	if s.nativeID == "" {
		// session/new can send updates before returning the root ID.
		s.nativeID = params.SessionId
	}
	announcesChild := u.ToolCall != nil || u.ToolCallUpdate != nil || u.SubagentUpdate != nil
	nativeID := s.updateSessionLocked(params.SessionId, tags, !announcesChild)
	path := s.agentPathLocked(nativeID)
	if len(path) == 0 && (!announcesChild || tags.ChildSessionID == "") {
		path = tags.AgentPath
	}

	frame := &agentdv1.NativeFrame{
		ProtocolFamily: agentdv1.ProtocolFamily_PROTOCOL_FAMILY_ACP,
		Direction:      agentdv1.FrameDirection_FRAME_DIRECTION_INBOUND,
		FrameType:      "session/update",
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
	s.recordLocked(&agentdv1.RecordEnvelope{
		NativeSessionId: string(nativeID),
		AgentPath:       path,
		Payload:         &agentdv1.RecordEnvelope_NativeFrame{NativeFrame: frame},
	})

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
			key: toolKey{nativeID, t.ToolCallId}, name: value(t.Name), title: t.Title, status: t.Status,
			input: t.RawInput, output: t.RawOutput, content: t.Content,
		}, true)
	case u.ToolCallUpdate != nil:
		t := u.ToolCallUpdate
		s.projectToolLocked(path, tags, toolUpdate{
			key: toolKey{nativeID, t.ToolCallId}, name: value(t.Name.Ptr()), title: value(t.Title.Ptr()), status: value(t.Status.Ptr()),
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
	return nil
}

func (s *acpSession) projectToolLocked(path []string, tags sessionTags, update toolUpdate, started bool) {
	state := s.tools[update.key]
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
	for _, raw := range []json.RawMessage{update.input, update.output} {
		child := toolChild(raw, state.name == "task")
		if child.ChildSessionID != "" {
			s.linkChildLocked(child.ChildSessionID, first(child.ParentSessionID, nativeID), first(child.ParentToolCallID, toolID), child.AgentPath)
		}
	}
	for _, item := range update.content {
		if item.Session != nil {
			s.linkChildLocked(item.Session.SessionId, nativeID, toolID, nil)
		}
	}

	if update.status == acpsdk.ToolCallStatusCompleted || update.status == acpsdk.ToolCallStatusFailed {
		s.semanticLocked(nativeID, path, &agentdv1.SemanticEvent{
			Kind:       agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_COMPLETED,
			ToolCallId: toolID,
			ToolName:   state.name,
			ResultJson: string(state.output),
			IsError:    update.status == acpsdk.ToolCallStatusFailed,
		})
		delete(s.tools, update.key)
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
