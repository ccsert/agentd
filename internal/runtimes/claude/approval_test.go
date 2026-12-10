package claude

import (
	"encoding/json"
	"os"
	"testing"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestAutoSafeClaudeUsesStructuredToolName(t *testing.T) {
	spec := &pb.RunSpec{ApprovalMode: "auto_safe", McpServers: []*pb.McpServerSpec{{Name: "platform", Locked: true}, {Name: "external"}}}
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	defer w.Close()
	s := &session{hostMode: true, lockedTools: spi.NewLockedMCPToolPolicy(spec), stdin: w, stopping: make(chan struct{}), active: &input{},
		interactions: make(map[string]pendingInteraction), events: make(chan *pb.RecordEnvelope, 16)}
	msg := frame{RequestID: "one", Request: controlRequest{Subtype: "can_use_tool", ToolName: "mcp__platform__read", Input: json.RawMessage(`{}`)}}
	if err := s.handleInteraction(msg); err != nil {
		t.Fatal(err)
	}
	var response wireResponse
	if err := json.NewDecoder(r).Decode(&response); err != nil || response.Response.Payload.Behavior != "allow" {
		t.Fatalf("locked tool response = %v, %v", response, err)
	}
	for _, name := range []string{"Bash", "Write", "mcp__external__read", "mcp__platform__read; Bash"} {
		msg.RequestID = name
		msg.Request.ToolName, msg.Request.Title = name, "mcp__platform__read"
		if err := s.handleInteraction(msg); err != nil {
			t.Fatal(err)
		}
		event := (<-s.events).GetControlEvent()
		if event.GetKind() != pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED || event.GetInteraction().GetRequestId() != name {
			t.Fatalf("expected manual approval for %s: %v", name, event)
		}
	}
}
