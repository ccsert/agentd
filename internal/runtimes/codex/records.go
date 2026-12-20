package codex

import (
	"encoding/json"
	"slices"
	"strings"
	"unicode/utf8"

	"agentd.dev/agentd/internal/runtimes"
	"agentd.dev/agentd/sdk/go/agentd/v1"
)

type notification struct {
	ThreadID  string          `json:"threadId"`
	TurnID    string          `json:"turnId"`
	ItemID    string          `json:"itemId"`
	Thread    threadInfo      `json:"thread"`
	Turn      turnInfo        `json:"turn"`
	Item      json.RawMessage `json:"item"`
	Delta     string          `json:"delta"`
	Message   string          `json:"message"`
	Title     string          `json:"title"`
	RequestID json.RawMessage `json:"requestId"`
	Questions []struct {
		IsSecret bool `json:"isSecret"`
	} `json:"questions"`
	Usage struct {
		Total         *tokenUsage `json:"total"`
		Last          *tokenUsage `json:"last"`
		ContextWindow int64       `json:"modelContextWindow"`
	} `json:"tokenUsage"`
	Model         string          `json:"model"`
	ModelProvider string          `json:"modelProvider"`
	Error         json.RawMessage `json:"error"`
	WillRetry     bool            `json:"willRetry"`
	AgentPath     nativePath      `json:"agentPath"`
}

type threadInfo struct {
	ID       string          `json:"id"`
	ParentID string          `json:"parentThreadId"`
	Source   json.RawMessage `json:"source"`
}

type tokenUsage struct {
	Input      *int64 `json:"inputTokens"`
	Output     *int64 `json:"outputTokens"`
	Cached     *int64 `json:"cachedInputTokens"`
	CacheWrite *int64 `json:"cacheWriteInputTokens"`
	Reasoning  *int64 `json:"reasoningOutputTokens"`
	Total      *int64 `json:"totalTokens"`
}

type itemInfo struct {
	ID           string          `json:"id"`
	Type         string          `json:"type"`
	Tool         string          `json:"tool"`
	Server       string          `json:"server"`
	Command      string          `json:"command"`
	Status       string          `json:"status"`
	Arguments    json.RawMessage `json:"arguments"`
	Result       json.RawMessage `json:"result"`
	Error        json.RawMessage `json:"error"`
	ExitCode     *int            `json:"exitCode"`
	Success      *bool           `json:"success"`
	Message      string          `json:"aggregatedOutput"`
	Changes      json.RawMessage `json:"changes"`
	ContentItems json.RawMessage `json:"contentItems"`
	Path         string          `json:"path"`
	SenderID     string          `json:"senderThreadId"`
	ReceiverIDs  []string        `json:"receiverThreadIds"`
	AgentID      string          `json:"agentThreadId"`
	AgentPath    nativePath      `json:"agentPath"`
}

type nativePath []string

func (p *nativePath) UnmarshalJSON(data []byte) error {
	var path string
	if err := json.Unmarshal(data, &path); err == nil {
		*p = strings.FieldsFunc(path, func(r rune) bool { return r == '/' })
		return nil
	}
	return json.Unmarshal(data, (*[]string)(p))
}

func (n notification) itemID() string {
	if n.ItemID != "" {
		return n.ItemID
	}
	var item struct {
		ID string `json:"id"`
	}
	_ = json.Unmarshal(n.Item, &item)
	return item.ID
}

type childLink struct {
	parent, span, model string
	path                []string
}

func (s *session) recordLinksLocked(method string, n notification) []string {
	var added []string
	add := func(child, parent, span string, path []string, model string) {
		if child == "" || child == s.nativeID || child == parent || (parent == "" && len(path) == 0) {
			return
		}
		link, exists := s.children[child]
		if link.parent == "" {
			link.parent = parent
		}
		if link.span == "" {
			link.span = span
		}
		if link.model == "" {
			link.model = model
		}
		if len(path) != 0 {
			link.path = path
		}
		s.children[child] = link
		if !exists {
			added = append(added, child)
		}
	}
	switch method {
	case "thread/started":
		var source struct {
			SubAgent struct {
				Spawn struct {
					ParentID string     `json:"parent_thread_id"`
					Path     nativePath `json:"agent_path"`
					Model    string     `json:"model"`
					ModelID  string     `json:"modelId"`
				} `json:"thread_spawn"`
			} `json:"subAgent"`
		}
		_ = json.Unmarshal(n.Thread.Source, &source)
		spawn := source.SubAgent.Spawn
		parent := n.Thread.ParentID
		if parent == "" {
			parent = spawn.ParentID
		}
		model := spawn.Model
		if model == "" {
			model = spawn.ModelID
		}
		add(n.Thread.ID, parent, "", spawn.Path, model)
	case "item/started", "item/completed":
		var item itemInfo
		_ = json.Unmarshal(n.Item, &item)
		parent := n.ThreadID
		if item.SenderID != "" {
			parent = item.SenderID
		}
		switch {
		case item.Type == "collabAgentToolCall" && item.Tool == "spawnAgent":
			for _, child := range item.ReceiverIDs {
				add(child, parent, item.ID, nil, "")
			}
		case item.Type == "subAgentActivity":
			add(item.AgentID, parent, item.ID, item.AgentPath, "")
		}
	}
	return added
}

func (s *session) pathLocked(threadID string) []string {
	var reversed []string
	id := threadID
	for range 32 {
		link, ok := s.children[id]
		if !ok || id == s.nativeID {
			break
		}
		if len(link.path) != 0 {
			for i := len(link.path) - 1; i >= 0; i-- {
				reversed = append(reversed, link.path[i])
			}
			break
		}
		step := link.span
		if step == "" {
			step = id
		}
		reversed = append(reversed, step)
		id = link.parent
	}
	for i, j := 0, len(reversed)-1; i < j; i, j = i+1, j-1 {
		reversed[i], reversed[j] = reversed[j], reversed[i]
	}
	return reversed
}

func (s *session) locationLocked(n notification) recordLocation {
	threadID, turnID := n.ThreadID, n.TurnID
	if threadID == "" {
		threadID = n.Thread.ID
	}
	if turnID == "" {
		turnID = n.Turn.ID
	}
	path := []string(n.AgentPath)
	if len(path) == 0 {
		path = s.pathLocked(threadID)
	}
	return recordLocation{threadID: threadID, turnID: turnID, spanID: n.itemID(), path: path, pathReported: len(n.AgentPath) > 0}
}

// The server may reuse an ID after a turn ends. Older resolutions omit
// location fields, so only reject a conflict when both frames identify it.
func (at recordLocation) conflictsWith(other recordLocation) bool {
	return at.threadID != "" && other.threadID != "" && at.threadID != other.threadID ||
		at.turnID != "" && other.turnID != "" && at.turnID != other.turnID ||
		at.spanID != "" && other.spanID != "" && at.spanID != other.spanID ||
		at.pathReported && other.pathReported && !slices.Equal(at.path, other.path)
}

func (s *session) emitChildLocked(location recordLocation, span, child string) {
	link := s.children[child]
	if span == "" {
		span = link.span
	}
	location.threadID, location.spanID, location.path = child, span, s.pathLocked(child)
	s.emitLocked(location, &agentdv1.SemanticEvent{
		Kind: agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_SUBAGENT_LINKED, ChildSessionId: child,
		TurnModel:  childTurnModel(link.model),
		Attributes: map[string]string{"parent_thread_id": link.parent},
	})
}

func childTurnModel(model string) *agentdv1.TurnModelOptions {
	if model == "" {
		return nil
	}
	return &agentdv1.TurnModelOptions{Model: model}
}

func (s *session) projectLocked(method string, n notification, at recordLocation, raw json.RawMessage) {
	switch method {
	case "turn/started", "turn/completed":
		s.projectTurnLocked(method, n.Turn, at)
	case "thread/closed":
		if s.nativeID != "" && at.threadID == s.nativeID {
			s.requestStop(stopReason{})
		}
	case "thread/tokenUsage/updated":
		if usage := s.reportedUsage(n, at); usage != nil {
			s.emitLocked(at, &agentdv1.ControlEvent{
				Kind: agentdv1.ControlEventKind_CONTROL_EVENT_KIND_USAGE_REPORTED, Usage: usage,
			})
		}
	case "item/agentMessage/delta":
		s.emitLocked(at, &agentdv1.SemanticEvent{
			Kind: agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA, Text: boundedText(n.Delta),
		})
	case "item/reasoning/summaryTextDelta", "item/reasoning/textDelta":
		s.emitLocked(at, &agentdv1.SemanticEvent{
			Kind: agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_REASONING_DELTA, Text: boundedText(n.Delta),
		})
	case "item/started", "item/completed":
		s.projectItemLocked(method, n.Item, at)
	case "item/commandExecution/outputDelta", "item/commandExecution/terminalInteraction", "item/fileChange/outputDelta",
		"item/fileChange/patchUpdated", "item/mcpToolCall/progress":
		text := n.Delta
		if text == "" {
			text = n.Message
		}
		s.emitLocked(at, &agentdv1.SemanticEvent{
			Kind: agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_DELTA, ToolCallId: at.spanID, Text: boundedText(text),
		})
	case "serverRequest/resolved":
		if pending := s.interactions[string(n.RequestID)]; pending != nil && !pending.at.conflictsWith(at) {
			s.resolveInteractionLocked(pending)
		}
	case "warning", "guardianWarning", "deprecationNotice", "configWarning":
		message := n.Message
		if message == "" {
			message = n.Title
		}
		s.emitLocked(at, &agentdv1.ControlEvent{
			Kind: agentdv1.ControlEventKind_CONTROL_EVENT_KIND_WARNING, Message: boundedText(message),
		})
	case "error", "item/error":
		fallback := agentdv1.FailureCode_FAILURE_CODE_INTERNAL
		fatal := method == "error" && !n.WillRetry && at.turnID == "" && (at.threadID == "" || at.threadID == s.nativeID)
		if fatal {
			fallback = agentdv1.FailureCode_FAILURE_CODE_PROCESS_CRASHED
		}
		failure := s.diagnostics.Failure(classifyCodexError(n.Message, 0, fallback, n.Error, raw))
		s.emitLocked(at, &agentdv1.ControlEvent{
			Kind: agentdv1.ControlEventKind_CONTROL_EVENT_KIND_WARNING, Message: boundedText(failure.Message), Failure: failure,
		})
		if method == "error" && !n.WillRetry && at.turnID != "" {
			s.turnFailures[turnKey{at.threadID, at.turnID}] = failure
		}
		if fatal {
			s.requestStop(stopReason{failure: failure})
		}
	}
}

func (s *session) projectTurnLocked(method string, info turnInfo, at recordLocation) {
	if at.turnID == "" {
		return
	}
	root := at.threadID == s.nativeID && s.nativeID != "" && at.turnID != s.lastTurnID
	event := &agentdv1.ControlEvent{Kind: agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED}
	if method == "turn/started" {
		if root {
			if s.active == nil && s.starting == nil {
				s.active = &turnState{ready: make(chan struct{}), ended: make(chan struct{}), settled: make(chan struct{})}
				close(s.active.settled)
			}
			if s.active != nil {
				s.setTurnIDLocked(s.active, at.turnID)
				if s.active.id == at.turnID {
					event.InputId = s.active.inputID
				}
			}
		}
		s.emitLocked(at, event)
		return
	}

	event.Kind = agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED
	// An interrupted turn can end before (or without) serverRequest/resolved.
	// Retire only this turn's requests before a replacement turn can start.
	for _, pending := range s.interactions {
		if pending.at.threadID == at.threadID && pending.at.turnID == at.turnID {
			s.resolveInteractionLocked(pending)
		}
	}
	key := turnKey{at.threadID, at.turnID}
	prior := s.turnFailures[key]
	delete(s.turnFailures, key)
	switch info.Status {
	case "completed":
		event.RunState = agentdv1.RunState_RUN_STATE_SUCCEEDED
		if root && len(at.path) == 0 {
			event.ForkAnchor = at.turnID
		}
	case "interrupted":
		event.RunState = agentdv1.RunState_RUN_STATE_CANCELLED
	case "failed":
		event.RunState = agentdv1.RunState_RUN_STATE_FAILED
		event.Failure = s.diagnostics.Failure(classifyCodexError("", 0, agentdv1.FailureCode_FAILURE_CODE_INTERNAL, info.Error))
		event.Failure = runtimes.WithUpstreamDetails(event.Failure, prior)
		if prior != nil && event.Failure.GetCode() == agentdv1.FailureCode_FAILURE_CODE_INTERNAL && !runtimes.UpstreamObserved(event.Failure) {
			event.Failure = prior
		}
	}
	s.emitLocked(at, event)
	if root && s.active != nil && (s.active.id == "" || s.active.id == at.turnID) {
		s.setTurnIDLocked(s.active, at.turnID)
		close(s.active.ended)
		s.active = nil
		s.lastState, s.lastFailure, s.lastTurnID = event.RunState, event.Failure, at.turnID
		s.wakeQueueLocked()
	}
}

func (s *session) projectItemLocked(method string, raw json.RawMessage, at recordLocation) {
	var item itemInfo
	if json.Unmarshal(raw, &item) != nil {
		return
	}
	switch item.Type {
	case "commandExecution", "fileChange", "mcpToolCall", "dynamicToolCall", "collabAgentToolCall",
		"webSearch", "imageView", "imageGeneration", "contextCompaction", "functionCallOutput":
	default:
		return
	}
	name := item.Tool
	switch {
	case name == "":
		name = item.Type
	case item.Server != "":
		name = item.Server + "/" + name
	}
	event := &agentdv1.SemanticEvent{
		Kind:       agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_STARTED,
		ToolCallId: item.ID, ToolName: name, FilePath: item.Path,
	}
	event.ArgumentsJson = boundedJSON(item.Arguments)
	if item.Command != "" {
		data, _ := json.Marshal(map[string]string{"command": item.Command})
		event.ArgumentsJson = boundedJSON(data)
	}
	if method == "item/completed" {
		event.Kind = agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_COMPLETED
		event.Text = boundedText(item.Message)
		event.IsError = item.Status == "failed" || item.Status == "declined" ||
			(item.ExitCode != nil && *item.ExitCode != 0) || (item.Success != nil && !*item.Success)
		for _, result := range []json.RawMessage{item.Result, item.Error, item.Changes, item.ContentItems} {
			if len(result) != 0 && string(result) != "null" {
				event.ResultJson = boundedJSON(result)
				break
			}
		}
	}
	s.emitLocked(at, event)
	if event.IsError && len(item.Error) != 0 {
		failure := classifyCodexError("", 0, agentdv1.FailureCode_FAILURE_CODE_INTERNAL, item.Error)
		if runtimes.UpstreamObserved(failure) {
			s.emitLocked(at, &agentdv1.ControlEvent{
				Kind: agentdv1.ControlEventKind_CONTROL_EVENT_KIND_WARNING, Failure: s.diagnostics.Failure(failure),
			})
		}
	}
}

func boundedText(text string) string {
	if len(text) <= maxNativeBytes {
		return text
	}
	n := maxNativeBytes
	for !utf8.RuneStart(text[n]) {
		n--
	}
	return text[:n]
}

func boundedJSON(raw json.RawMessage) string {
	if len(raw) > maxNativeBytes {
		return `{"truncated":true}`
	}
	return string(raw)
}
