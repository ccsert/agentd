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

func TestAutoSafeClaudeUnattendedDeclinesUntrustedTools(t *testing.T) {
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	defer writer.Close()
	spec := &pb.RunSpec{ApprovalMode: "auto_safe", UserQuestionsMode: "unattended",
		McpServers: []*pb.McpServerSpec{{Name: "platform", Locked: true}}}
	s := &session{hostMode: spi.EffectiveUserQuestionsMode(spec) == "host", lockedTools: spi.NewLockedMCPToolPolicy(spec),
		stdin: writer, active: &input{}, stopping: make(chan struct{}),
		interactions: make(map[string]pendingInteraction), events: make(chan *pb.RecordEnvelope, 4)}
	decoder := json.NewDecoder(reader)
	for _, tc := range []struct{ tool, want string }{{"mcp__platform__read", "allow"}, {"Bash", "deny"}, {"AskUserQuestion", "deny"}} {
		msg := frame{RequestID: tc.tool, Request: controlRequest{Subtype: "can_use_tool", ToolName: tc.tool, Input: json.RawMessage("{}")}}
		if err := s.handleInteraction(msg); err != nil {
			t.Fatal(err)
		}
		var response wireResponse
		if err := decoder.Decode(&response); err != nil || response.Response.Payload == nil || response.Response.Payload.Behavior != tc.want {
			t.Fatalf("%s = %v, %v", tc.tool, response, err)
		}
		if tc.want == "deny" {
			warning, resolved := (<-s.events).GetControlEvent(), (<-s.events).GetControlEvent()
			if warning.GetKind() != pb.ControlEventKind_CONTROL_EVENT_KIND_WARNING ||
				resolved.GetKind() != pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_RESOLVED ||
				resolved.GetInteraction().GetRequestId() != tc.tool {
				t.Fatalf("missing denial evidence: %v %v", warning, resolved)
			}
		}
	}
	if len(s.interactions) != 0 || len(s.events) != 0 {
		t.Fatal("automatically handled interactions created pending requests")
	}
}
