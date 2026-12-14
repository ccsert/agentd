package acp

import (
	"encoding/json"
	"strconv"
	"strings"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	acpsdk "github.com/coder/acp-go-sdk"
)

const (
	openCodeChildMethod  = "opencode/session/child_update"
	openCodeChildUpdates = "opencode/child-session-updates"
	codeModeHint         = "Only call tools listed for this session. If MCP uses Code Mode, use the exposed execute tool. If search is available there, first call search({namespace: name}) using the listed namespace. Use the exact qualified names and signatures from the catalog. Never guess prefixes, assume a top-level tool exists, or retry a failed call blindly."
)

func openCodeVersion(version string) (int, int) {
	version = strings.TrimPrefix(strings.TrimPrefix(strings.TrimSpace(version), "opencode "), "v")
	parts := strings.SplitN(version, ".", 3)
	if len(parts) != 3 {
		return 0, 0
	}
	major, majorErr := strconv.Atoi(parts[0])
	minor, minorErr := strconv.Atoi(parts[1])
	if majorErr != nil || minorErr != nil || parts[2] == "" || parts[2][0] < '0' || parts[2][0] > '9' {
		return 0, 0
	}
	return major, minor
}

func (d *Driver) clientCapabilities(version string, hostQuestions bool) *acpsdk.ClientCapabilities {
	var caps acpsdk.ClientCapabilities
	if hostQuestions {
		caps.Elicitation = &acpsdk.ElicitationCapabilities{
			Form: &acpsdk.ElicitationFormCapabilities{},
			Url:  &acpsdk.ElicitationUrlCapabilities{},
		}
	}
	// Older OpenCode lines may switch off the legacy forwarding channel
	// when the extension is advertised. Keep their existing behavior.
	if major, minor := openCodeVersion(version); d.spec.ID == "opencode" && major == 2 && minor >= 3 {
		caps.Meta = acpsdk.Meta{openCodeChildUpdates: json.RawMessage("true")}
	}
	if caps.Elicitation == nil && caps.Meta == nil {
		return nil
	}
	return &caps
}

func (d *Driver) toolInstructions(version string, servers []acpsdk.McpServer) string {
	major, _ := openCodeVersion(version)
	if d.spec.ID == "opencode" && len(servers) > 0 && (major == 0 || major == 2) {
		return codeModeHint
	}
	return ""
}

type childNotification struct {
	Root   acpsdk.SessionId `json:"rootSessionId"`
	Parent acpsdk.SessionId `json:"parentSessionId"`
	Child  acpsdk.SessionId `json:"childSessionId"`
	Type   string           `json:"type"`
	Status string           `json:"status"`
}

func (s *acpSession) receiveChildLocked(n childNotification, update acpsdk.SessionUpdate, tags sessionTags, raw, rawStatus json.RawMessage) *acpsdk.RequestError {
	if !s.openCodeChildren {
		return nil
	}
	if n.Root == "" || n.Parent == "" || n.Child == "" || n.Child == n.Root || n.Child == n.Parent ||
		(s.nativeID != "" && s.nativeID != n.Root) || s.wouldCycle(n.Child, n.Parent) {
		return acpsdk.NewInvalidParams("invalid child session relationship")
	}
	switch n.Type {
	case "update":
		if update.Validate() != nil {
			return acpsdk.NewInvalidParams("invalid child update")
		}
	case "status":
		if n.Status == "" {
			return acpsdk.NewInvalidParams("missing child status")
		}
	default:
		return acpsdk.NewInvalidParams("unknown child notification")
	}
	if s.nativeID == "" {
		s.nativeID = n.Root
	}
	edge := s.children[n.Child]
	edge.background = true
	s.children[n.Child] = edge
	s.linkChildLocked(n.Child, n.Parent, "", nil)
	path := s.agentPathLocked(n.Child)
	s.nativeUpdateLocked(n.Child, path, openCodeChildMethod, raw)
	if n.Type == "update" {
		s.projectUpdateLocked(n.Child, path, tags, update, rawStatus)
		return nil
	}
	// A background task may outlive the root prompt. Publish the lifecycle
	// on the child edge only, without changing the root run state.
	edge = s.children[n.Child]
	if n.Status == edge.status {
		return nil
	}
	switch n.Status {
	case "created", "running", "completed", "failed", "interrupted":
		edge.status = n.Status
		s.children[n.Child] = edge
		s.semanticLocked(n.Child, path, &pb.SemanticEvent{
			Kind:           pb.SemanticEventKind_SEMANTIC_EVENT_KIND_SUBAGENT_LINKED,
			ChildSessionId: string(n.Child), ToolCallId: edge.toolID,
			Attributes: map[string]string{"status": n.Status, "parent_session_id": string(n.Parent)},
		})
	}
	return nil
}

func (s *acpSession) wouldCycle(child, parent acpsdk.SessionId) bool {
	for i := 0; parent != "" && parent != s.nativeID; i++ {
		if parent == child || i > len(s.children) {
			return true
		}
		parent = s.children[parent].parent
	}
	return false
}
