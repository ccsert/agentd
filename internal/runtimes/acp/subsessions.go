package acp

import (
	"encoding/json"
	"slices"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	acpsdk "github.com/coder/acp-go-sdk"
)

const openCodeChildSessionKey = "opencode/child-session"

type sessionTags struct {
	SessionID        acpsdk.SessionId `json:"sessionId"`
	ParentSessionID  acpsdk.SessionId `json:"parentSessionId"`
	ChildSessionID   acpsdk.SessionId `json:"childSessionId"`
	SubsessionID     acpsdk.SessionId `json:"subsessionId"`
	ParentToolCallID string           `json:"parentToolCallId"`
	AgentPath        []string         `json:"agentPath"`
	forwardedID      acpsdk.SessionId
}

type childSession struct {
	background bool
	status     string
	parent     acpsdk.SessionId
	toolID     string
	path       []string
}

func readSessionTags(sources ...acpsdk.Meta) sessionTags {
	var tags sessionTags
	for _, source := range sources {
		var fields sessionTags
		for key, target := range map[string]any{
			"sessionId":        &fields.SessionID,
			"parentSessionId":  &fields.ParentSessionID,
			"childSessionId":   &fields.ChildSessionID,
			"subsessionId":     &fields.SubsessionID,
			"parentToolCallId": &fields.ParentToolCallID,
			"agentPath":        &fields.AgentPath,
		} {
			if raw := source[key]; len(raw) != 0 {
				_ = json.Unmarshal(raw, target)
			}
		}
		var forwarded struct {
			ID               acpsdk.SessionId `json:"id"`
			ParentID         acpsdk.SessionId `json:"parentID"`
			ParentToolCallID string           `json:"parentToolCallId"`
		}
		if raw := source[openCodeChildSessionKey]; len(raw) != 0 && json.Unmarshal(raw, &forwarded) == nil && forwarded.ID != "" {
			tags.forwardedID = forwarded.ID
			fields.ParentSessionID = first(forwarded.ParentID, fields.ParentSessionID)
			fields.ParentToolCallID = first(forwarded.ParentToolCallID, fields.ParentToolCallID)
		}
		tags.SessionID = first(fields.SessionID, tags.SessionID)
		tags.ParentSessionID = first(fields.ParentSessionID, tags.ParentSessionID)
		tags.ChildSessionID = first(fields.ChildSessionID, fields.SubsessionID, tags.ChildSessionID)
		tags.ParentToolCallID = first(fields.ParentToolCallID, tags.ParentToolCallID)
		if len(fields.AgentPath) != 0 {
			tags.AgentPath = fields.AgentPath
		}
	}
	return tags
}

func (s *acpSession) updateSessionLocked(addressed acpsdk.SessionId, tags sessionTags, childTraffic bool) acpsdk.SessionId {
	source := first(tags.forwardedID, addressed, s.nativeID)
	if source == s.nativeID && tags.SessionID != "" && tags.SessionID != s.nativeID {
		source = tags.SessionID
	}
	if source == s.nativeID && childTraffic {
		source = first(tags.ChildSessionID, source)
	}
	if source != s.nativeID {
		s.linkChildLocked(source, tags.ParentSessionID, tags.ParentToolCallID, tags.AgentPath)
	}
	return source
}

func (s *acpSession) linkChildLocked(child, parent acpsdk.SessionId, tool string, path []string) {
	if child == "" || child == s.nativeID || parent == child {
		return
	}
	edge, known := s.children[child]
	previous := edge
	edge.parent = first(parent, edge.parent)
	edge.toolID = first(tool, edge.toolID)
	if len(path) != 0 {
		edge.path = path
	}
	s.children[child] = edge
	if (!known || previous.toolID != edge.toolID || previous.parent != edge.parent) && !(edge.background && edge.toolID == "") {
		s.semanticLocked(child, s.agentPathLocked(child), &agentdv1.SemanticEvent{
			Kind:           agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_SUBAGENT_LINKED,
			ChildSessionId: string(child),
			ToolCallId:     edge.toolID,
		})
	}
}

func (s *acpSession) agentPathLocked(id acpsdk.SessionId) []string {
	var reversed []string
	visited := make(map[acpsdk.SessionId]bool)
	for id != "" && id != s.nativeID && !visited[id] {
		visited[id] = true
		edge := s.children[id]
		if len(edge.path) != 0 {
			slices.Reverse(reversed)
			path := slices.Clone(edge.path)
			return append(path, reversed...)
		}
		reversed = append(reversed, first(edge.toolID, string(id)))
		id = edge.parent
	}
	slices.Reverse(reversed)
	return reversed
}

// Read structured child IDs from a known tool payload. Output text and
// arbitrary nested tool arguments are never interpreted as relationship data.
func toolChild(raw json.RawMessage, task bool) sessionTags {
	if len(raw) == 0 || raw[0] != '{' {
		return sessionTags{}
	}
	var data struct {
		sessionTags
		Metadata acpsdk.Meta `json:"metadata"`
		Meta     acpsdk.Meta `json:"_meta"`
	}
	if err := json.Unmarshal(raw, &data); err != nil {
		return sessionTags{}
	}
	metadata := readSessionTags(data.Metadata, data.Meta)
	if task && metadata.SessionID == "" {
		_ = json.Unmarshal(data.Metadata["sessionID"], &metadata.SessionID)
	}
	metadata.ChildSessionID = first(data.ChildSessionID, data.SubsessionID, metadata.ChildSessionID, metadata.forwardedID)
	metadata.ParentSessionID = first(metadata.ParentSessionID, data.ParentSessionID)
	metadata.ParentToolCallID = first(metadata.ParentToolCallID, data.ParentToolCallID)
	if len(metadata.AgentPath) == 0 {
		metadata.AgentPath = data.AgentPath
	}
	if metadata.ChildSessionID == "" && (task || metadata.ParentSessionID != "" || metadata.ParentToolCallID != "") {
		metadata.ChildSessionID = first(metadata.SessionID, data.SessionID)
	}
	return metadata
}
