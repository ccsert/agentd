package claude

import (
	"encoding/json"
	"slices"
	"strings"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

type projection struct {
	lastAssistantUUID string
	messages          map[string]*projectedMessage
	startedTools      map[string]bool
	completedTools    map[string]bool
	parents           map[string]string
}

type projectedMessage struct {
	id     string
	blocks map[int]*projectedBlock
}

type projectedBlock struct {
	block
	streamed  strings.Builder
	arguments strings.Builder
	snapshot  bool
}

func (p *projection) resetTurn() {
	p.lastAssistantUUID = ""
	p.messages = nil
	p.startedTools = nil
	p.completedTools = nil
}

func (s *session) projectPartial(f frame) {
	p := &s.projection
	if p.messages == nil {
		p.messages = make(map[string]*projectedMessage)
	}
	m := p.messages[f.Parent]
	if m == nil || f.Event.Type == "message_start" {
		m = &projectedMessage{id: f.Event.Message.ID, blocks: make(map[int]*projectedBlock)}
		p.messages[f.Parent] = m
	}
	ev := f.Event
	switch ev.Type {
	case "content_block_start":
		b := &projectedBlock{block: ev.ContentBlock}
		m.blocks[ev.Index] = b
		switch b.Type {
		case "tool_use":
			if b.Name == "Task" || b.Name == "Agent" {
				s.linkSubagent(f.Parent, b.ID)
			}
		case "tool_result":
			s.completeTool(f.Parent, b.block)
		case "text":
			b.streamed.WriteString(b.Text)
			s.text(f.Parent, b.Text, false)
		case "thinking":
			b.streamed.WriteString(b.Thinking)
			s.text(f.Parent, b.Thinking, true)
		}
	case "content_block_delta":
		b := m.blocks[ev.Index]
		if b == nil {
			b = &projectedBlock{}
			m.blocks[ev.Index] = b
		}
		switch ev.Delta.Type {
		case "text_delta":
			b.Type = "text"
			b.streamed.WriteString(ev.Delta.Text)
			s.text(f.Parent, ev.Delta.Text, false)
		case "thinking_delta":
			b.Type = "thinking"
			b.streamed.WriteString(ev.Delta.Thinking)
			s.text(f.Parent, ev.Delta.Thinking, true)
		case "input_json_delta":
			b.arguments.WriteString(ev.Delta.PartialJSON)
		}
	case "content_block_stop":
		if b := m.blocks[ev.Index]; b != nil && b.Type == "tool_use" {
			if args := json.RawMessage(b.arguments.String()); len(args) > 0 {
				if !json.Valid(args) {
					// The full assistant message can still supply the arguments.
					return
				}
				b.Input = args
			}
			s.startTool(f.Parent, b.block)
		}
	}
}

func (s *session) projectMessage(f frame, user bool) {
	var blocks []block
	if err := json.Unmarshal(f.Message.Content, &blocks); err != nil {
		var text string
		if json.Unmarshal(f.Message.Content, &text) == nil && !user {
			s.text(f.Parent, text, false)
		}
		return
	}
	for _, b := range blocks {
		switch b.Type {
		case "tool_use":
			s.startTool(f.Parent, b)
		case "tool_result":
			s.completeTool(f.Parent, b)
		case "text", "thinking":
			if !user {
				text := b.Text
				thinking := b.Type == "thinking"
				if thinking {
					text = b.Thinking
				}
				s.text(f.Parent, s.snapshotRemainder(f, b.Type, text), thinking)
			}
		}
	}
}

func (s *session) snapshotRemainder(f frame, blockType, value string) string {
	m := s.projection.messages[f.Parent]
	if m == nil || m.id != "" && f.Message.ID != "" && m.id != f.Message.ID {
		return value
	}
	var matching *projectedBlock
	longest := 0
	for _, b := range m.blocks {
		if b.Type != blockType || b.snapshot {
			continue
		}
		prefix := b.streamed.String()
		if len(prefix) > longest && strings.HasPrefix(value, prefix) {
			matching, longest = b, len(prefix)
		}
	}
	if matching != nil {
		matching.snapshot = true
	}
	return value[longest:]
}

func (s *session) text(parent, value string, thinking bool) {
	if value == "" {
		return
	}
	kind := pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA
	if thinking {
		kind = pb.SemanticEventKind_SEMANTIC_EVENT_KIND_REASONING_DELTA
	}
	s.semantic(parent, &pb.SemanticEvent{Kind: kind, Text: value})
}

func (s *session) startTool(parent string, b block) {
	p := &s.projection
	if b.ID != "" {
		if p.startedTools[b.ID] {
			return
		}
		if p.startedTools == nil {
			p.startedTools = make(map[string]bool)
		}
		p.startedTools[b.ID] = true
	}
	s.semantic(parent, &pb.SemanticEvent{Kind: pb.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_STARTED,
		ToolCallId: b.ID, ToolName: b.Name, ArgumentsJson: string(b.Input)})
	if b.Name == "Task" || b.Name == "Agent" {
		s.linkSubagent(parent, b.ID)
	}
}

func (s *session) completeTool(parent string, b block) {
	p := &s.projection
	if b.ToolUseID != "" {
		if p.completedTools[b.ToolUseID] {
			return
		}
		if p.completedTools == nil {
			p.completedTools = make(map[string]bool)
		}
		p.completedTools[b.ToolUseID] = true
	}
	s.semantic(parent, &pb.SemanticEvent{Kind: pb.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_COMPLETED,
		ToolCallId: b.ToolUseID, ResultJson: string(b.Content), IsError: b.IsError})
}

func (s *session) linkSubagent(parent, toolID string) {
	if _, known := s.projection.parents[toolID]; known || toolID == "" || toolID == parent {
		return
	}
	if s.projection.parents == nil {
		s.projection.parents = make(map[string]string)
	}
	s.projection.parents[toolID] = parent
	s.semantic(parent, &pb.SemanticEvent{Kind: pb.SemanticEventKind_SEMANTIC_EVENT_KIND_SUBAGENT_LINKED, ToolCallId: toolID})
}

// Resolve on emission so a late ancestor can enrich future records without
// changing already published paths. IDs come from the runtime and may cycle.
func (p *projection) agentPath(parent string) []string {
	var path []string
	seen := make(map[string]struct{})
	for parent != "" {
		if _, ok := seen[parent]; ok {
			break
		}
		seen[parent] = struct{}{}
		path = append(path, parent)
		parent = p.parents[parent]
	}
	slices.Reverse(path)
	return path
}
