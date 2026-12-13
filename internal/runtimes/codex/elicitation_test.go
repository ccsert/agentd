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
		{ID: json.RawMessage(`"c"`), Method: "mcpServer/elicitation/request", Params: json.RawMessage(`{"serverName":"restricted","mode":"url","url":"https://example.invalid/approve","message":"Review this URL"}`)},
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
	s.nativeID = "main"
	s.lockedMCP = map[string]string{"platform": threadMCPRegistration}
	type decision struct{ Action, Decision string }
	resolutions := make(map[string]bool)
	empty := `"requestedSchema":{"type":"object","properties":{}}`
	for _, tc := range []struct {
		name, params string
		want         decision
	}{
		{"verified empty", `"serverName":"platform","environmentId":null,"mode":"form",` + empty, decision{Action: "accept"}},
		{"URL", `"serverName":"platform","environmentId":null,"mode":"url","url":"https://example.invalid/approve"`, decision{Action: "decline"}},
		{"nonempty", `"serverName":"platform","environmentId":null,"mode":"form","requestedSchema":{"type":"object","properties":{"value":{"type":"string"}}}`, decision{Action: "decline"}},
		{"different environment", `"serverName":"platform","environmentId":"other","mode":"form",` + empty, decision{Action: "decline"}},
		{"unscoped", `"serverName":"platform","mode":"form",` + empty, decision{Action: "decline"}},
		{"unknown mode", `"serverName":"platform","environmentId":null,"mode":"unknown",` + empty, decision{Action: "decline"}},
		{"missing schema", `"serverName":"platform","environmentId":null,"mode":"form"`, decision{Action: "decline"}},
		{"schema applicator", `"serverName":"platform","environmentId":null,"mode":"form","requestedSchema":{"type":"object","properties":{},"allOf":[{"required":["value"]}]}`, decision{Action: "decline"}},
		{"invalid schema", `"serverName":"platform","environmentId":null,"mode":"form","requestedSchema":42`, decision{Action: "decline"}},
		{"unverified", `"serverName":"restricted","environmentId":null,"mode":"form",` + empty, decision{Action: "decline"}},
		{"shell", "", decision{Decision: "decline"}},
	} {
		msg := rpcMessage{ID: json.RawMessage("1"), Method: "item/commandExecution/requestApproval"}
		if tc.params != "" {
			msg.Method = "mcpServer/elicitation/request"
			msg.Params = json.RawMessage(`{"threadId":"main",` + tc.params + "}")
		}
		wire := make(chan []byte, 1)
		go func() {
			select {
			case w := <-s.writes:
				wire <- w.data
				w.done <- nil
			case <-t.Context().Done():
			}
		}()
		if !s.handleInteraction(msg, recordLocation{}) {
			t.Fatal("automatic handling failed")
		}
		var response struct{ Result decision }
		if err := json.Unmarshal(<-wire, &response); err != nil || response.Result != tc.want {
			t.Fatalf("%s response = %v, err=%v; want %v", tc.name, response, err, tc.want)
		}
		if tc.want.Action != "accept" {
			warning := (<-s.events).GetControlEvent()
			resolved := (<-s.events).GetControlEvent()
			id := resolved.GetInteraction().GetRequestId()
			if warning.GetKind() != agentdv1.ControlEventKind_CONTROL_EVENT_KIND_WARNING ||
				resolved.GetKind() != agentdv1.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_RESOLVED ||
				id == "" || resolutions[id] || len(resolutions) == 0 && id != string(msg.ID) {
				t.Fatalf("missing denial receipts: %v, %v", warning, resolved)
			}
			resolutions[id] = true
		}
		if len(s.interactions) != 0 || len(s.events) != 0 {
			t.Fatal("automatic response created a pending interaction")
		}
	}
}
