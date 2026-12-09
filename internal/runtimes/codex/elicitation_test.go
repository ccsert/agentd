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
