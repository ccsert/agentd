package codex

import (
	"encoding/json"
	"testing"

	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestCodexMCPElicitationApprovalParsingAndResult(t *testing.T) {
	msg := rpcMessage{
		ID:     json.RawMessage(`"elic-1"`),
		Method: "mcpServer/elicitation/request",
		Params: json.RawMessage(`{"serverName":"control","mode":"form","message":"Allow tool?","requestedSchema":{"type":"object","properties":{}}}`),
	}
	p, err := parseInteraction(msg, recordLocation{})
	if err != nil {
		t.Fatalf("parseInteraction: %v", err)
	}
	if p.serverName != "control" || p.formFields || p.requests[0].GetKind() != "approval" {
		t.Fatalf("unexpected parsed elicitation: server=%q formFields=%t kind=%q", p.serverName, p.formFields, p.requests[0].GetKind())
	}

	// Host or locked unattended approval without explicit JSON body accepts cleanly.
	accepted, err := p.result(&agentdv1.AnswerInteractionCommand{Approved: true})
	if err != nil {
		t.Fatalf("accept without body: %v", err)
	}
	raw, _ := json.Marshal(accepted)
	if string(raw) != `{"action":"accept","content":{}}` {
		t.Fatalf("unexpected accept payload: %s", raw)
	}

	// Declined (or nil in unattended mode for unlocked servers) declines cleanly.
	declined, err := p.result(nil)
	if err != nil {
		t.Fatalf("decline: %v", err)
	}
	raw, _ = json.Marshal(declined)
	if string(raw) != `{"action":"decline"}` {
		t.Fatalf("unexpected decline payload: %s", raw)
	}

	// Form-with-properties still requires a JSON object answer.
	formMsg := rpcMessage{
		ID:     json.RawMessage(`"elic-2"`),
		Method: "mcpServer/elicitation/request",
		Params: json.RawMessage(`{"serverName":"control","mode":"form","message":"Fill form","requestedSchema":{"type":"object","properties":{"env":{"type":"string"}}}}`),
	}
	fp, err := parseInteraction(formMsg, recordLocation{})
	if err != nil || !fp.formFields || fp.requests[0].GetKind() != "question" {
		t.Fatalf("expected form elicitation to remain question: err=%v formFields=%t", err, fp.formFields)
	}
	if _, err := fp.result(&agentdv1.AnswerInteractionCommand{Approved: true}); err == nil {
		t.Fatal("expected empty answer to be rejected when form properties exist")
	}

	// Verify session tracks only Locked MCP servers for unattended auto-approval.
	sess := newSession(spi.OpenRequest{Spec: &agentdv1.RunSpec{
		McpServers: []*agentdv1.McpServerSpec{
			{Name: "control", Transport: "http", Endpoint: "http://127.0.0.1:8080/mcp", Locked: true},
			{Name: "user-extra", Transport: "http", Endpoint: "http://127.0.0.1:9090/mcp", Locked: false},
		},
	}})
	if !sess.lockedMCP["control"] || sess.lockedMCP["user-extra"] {
		t.Fatalf("unexpected lockedMCP map: %+v", sess.lockedMCP)
	}
}

func TestAutoSafeCodexFallsBackToHostForMCPAndShell(t *testing.T) {
	req := spi.OpenRequest{Spec: &agentdv1.RunSpec{ApprovalMode: "auto_safe",
		McpServers: []*agentdv1.McpServerSpec{{Name: "restricted", Transport: "http", Endpoint: "http://127.0.0.1:8741", Locked: true, AllowedTools: []string{"read"}}}}}
	_, params, err := sessionConfig(req)
	if err != nil || params.ApprovalPolicy != "on-request" {
		t.Fatalf("policy = %v, %v", params.ApprovalPolicy, err)
	}
	s := newSession(req)
	for _, msg := range []rpcMessage{
		{ID: json.RawMessage(`"a"`), Method: "mcpServer/elicitation/request", Params: json.RawMessage(`{"serverName":"restricted","mode":"form","message":"Allow?"}`)},
		{ID: json.RawMessage(`"b"`), Method: "item/commandExecution/requestApproval", Params: json.RawMessage(`{"command":"echo mcp__platform__read"}`)},
	} {
		if !s.handleInteraction(msg, recordLocation{}) {
			t.Fatal("interaction handling failed")
		}
		event := (<-s.events).GetControlEvent()
		if event.GetKind() != agentdv1.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED {
			t.Fatalf("expected host interaction for %s, got %v", msg.Method, event)
		}
	}
}

func TestAutoSafeCodexUnattendedResponses(t *testing.T) {
	req := spi.OpenRequest{Spec: &agentdv1.RunSpec{ApprovalMode: "auto_safe", UserQuestionsMode: "unattended",
		McpServers: []*agentdv1.McpServerSpec{{Name: "platform", Locked: true}, {Name: "restricted", Locked: true, AllowedTools: []string{"read"}}}}}
	s := newSession(req)
	type decision struct{ Action, Decision string }
	for _, tc := range []struct {
		msg  rpcMessage
		want decision
	}{
		{rpcMessage{ID: json.RawMessage("1"), Method: "mcpServer/elicitation/request", Params: json.RawMessage(`{"serverName":"platform","mode":"form"}`)}, decision{Action: "accept"}},
		{rpcMessage{ID: json.RawMessage("2"), Method: "mcpServer/elicitation/request", Params: json.RawMessage(`{"serverName":"restricted","mode":"form"}`)}, decision{Action: "decline"}},
		{rpcMessage{ID: json.RawMessage("3"), Method: "item/commandExecution/requestApproval"}, decision{Decision: "decline"}},
	} {
		wire := make(chan []byte, 1)
		go func() {
			select {
			case w := <-s.writes:
				wire <- w.data
				w.done <- nil
			case <-t.Context().Done():
			}
		}()
		if !s.handleInteraction(tc.msg, recordLocation{}) {
			t.Fatal("automatic handling failed")
		}
		var response struct{ Result decision }
		if err := json.Unmarshal(<-wire, &response); err != nil || response.Result != tc.want {
			t.Fatalf("automatic response = %v, err=%v; want %v", response, err, tc.want)
		}
		if tc.want.Action != "accept" {
			warning := (<-s.events).GetControlEvent()
			resolved := (<-s.events).GetControlEvent()
			if warning.GetKind() != agentdv1.ControlEventKind_CONTROL_EVENT_KIND_WARNING ||
				resolved.GetKind() != agentdv1.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_RESOLVED ||
				resolved.GetInteraction().GetRequestId() != string(tc.msg.ID) {
				t.Fatalf("missing denial receipts: %v, %v", warning, resolved)
			}
		}
		if len(s.interactions) != 0 || len(s.events) != 0 {
			t.Fatal("automatic response created a pending interaction")
		}
	}
}
