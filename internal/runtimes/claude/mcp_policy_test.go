package claude

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestClaudeRestrictedStartup(t *testing.T) {
	for _, tc := range []struct{ scenario, reason string }{
		{"ok", ""},
		{"init-unsupported", "initialize"},
		{"settings-unsupported", "get_settings"},
		{"missing-ask", "permissions.ask"},
		{"status-unsupported", "mcp_status"},
		{"duplicate-server", "ambiguous"},
		{"wrong-source", "non-injected"},
		{"normalized-tool", "ambiguous MCP tool"},
		{"missing-tool", "allowed MCP tool"},
		{"no-reply", "verification timed out"},
	} {
		t.Run(tc.scenario, func(t *testing.T) {
			dir := t.TempDir()
			d := New("fixture")
			d.newCommand = func(ctx context.Context, _ string, args ...string) *exec.Cmd {
				cmd := exec.CommandContext(ctx, os.Args[0], append([]string{"-test.run=^TestClaudeFakeCLI$", "--"}, args...)...)
				cmd.Env = append(os.Environ(), "AGENTD_FAKE_CLAUDE=mcp-policy-"+tc.scenario, "AGENTD_FAKE_DIR="+dir, "GORACE=atexit_sleep_ms=0")
				return cmd
			}
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			s, err := d.OpenSession(ctx, spi.OpenRequest{ResolvedWorkdir: dir, ScratchDir: dir, Spec: &pb.RunSpec{
				Prompt: "initial", UserConfigurationMode: "exclude", ApprovalMode: "auto",
				McpServers: []*pb.McpServerSpec{{Name: "fixture", Transport: "http", Endpoint: "http://127.0.0.1:1",
					AllowedTools: []string{"read-item"}}},
			}})
			if tc.reason != "" {
				var startup *spi.StartupError
				if s != nil || !errors.As(err, &startup) || startup.Code != pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION ||
					!strings.Contains(startup.Message, tc.reason) {
					t.Fatalf("session=%v, error=%v, expected reason %q", s, err, tc.reason)
				}
				if _, err := os.Stat(filepath.Join(dir, "prompt-received")); !errors.Is(err, os.ErrNotExist) {
					t.Fatal("the runtime received a prompt before verification")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close(t.Context(), true)
			for {
				record := nextRecord(t, s.(*session))
				if strings.Contains(record.GetNativeFrame().GetRawJson(), "config-secret") {
					t.Fatal("readback config was recorded")
				}
				if record.GetControlEvent().GetKind() == pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED {
					break
				}
			}
			if s.(*session).ParkForReuse() {
				t.Fatal("retained a subprocess with a startup-bound MCP policy")
			}
		})
	}
}

func TestClaudeRejectsAmbiguousMCPNames(t *testing.T) {
	for _, tc := range []struct{ server, tool, second string }{
		{"fixture", "*", ""}, {"fixture", "read.name", ""}, {"fixture_", "read", ""},
		{"fixture", "read", "fix.ture"}, {"fixture", "read", "fixture"},
	} {
		servers := []*pb.McpServerSpec{{Name: tc.server, AllowedTools: []string{tc.tool}}}
		if tc.second != "" {
			servers = append(servers, &pb.McpServerSpec{Name: tc.second})
		}
		if _, err := newMCPPolicy(&pb.RunSpec{UserConfigurationMode: "exclude", McpServers: servers}); err == nil {
			t.Fatalf("accepted ambiguous server/tool configuration: %+v", tc)
		}
	}
}

func (c fakeCLI) restrictedMCP(initID, scenario string, flags []string) error {
	joined := strings.Join(flags, " ")
	for _, required := range []string{"--permission-prompts host --permission-prompt-tool stdio", "--strict-mcp-config"} {
		if !strings.Contains(joined, required) {
			return fmt.Errorf("missing Claude policy flag %q", required)
		}
	}
	i := slices.Index(flags, "--settings")
	if i == -1 || i+1 >= len(flags) || flags[i+1] != `{"permissions":{"ask":["mcp__fixture__*"]}}` {
		return errors.New("missing exact MCP ask rule")
	}
	reply := func(id, payload string) {
		if payload == "" {
			c.emit(fmt.Sprintf(`{"type":"control_response","response":{"subtype":"error","request_id":%q,"error":"unsupported subtype"}}`, id))
			return
		}
		c.emit(fmt.Sprintf(`{"type":"control_response","response":{"subtype":"success","request_id":%q,"response":%s}}`, id, payload))
	}
	noPrompt := func() error {
		var in wireRequest
		if err := c.d.Decode(&in); err == nil && in.Type == "user" {
			return os.WriteFile(filepath.Join(os.Getenv("AGENTD_FAKE_DIR"), "prompt-received"), nil, 0o600)
		}
		return nil
	}
	if scenario == "init-unsupported" {
		reply(initID, "")
		return noPrompt()
	}
	reply(initID, "{}")
	id, err := c.request("get_settings")
	if err != nil {
		return err
	}
	switch scenario {
	case "settings-unsupported":
		reply(id, "")
		return noPrompt()
	case "missing-ask":
		reply(id, `{"effective":{"permissions":{"allow":["mcp__fixture__*"]}}}`)
		return noPrompt()
	case "no-reply":
		return noPrompt()
	}
	reply(id, `{"effective":{"permissions":{"ask":["mcp__fixture__*"]}}}`)
	id, err = c.request("mcp_status")
	if err != nil {
		return err
	}
	entry := `{"name":"fixture","source":"dynamic","scope":"dynamic","status":"connected","tools":[{"name":"read-item"},{"name":"read_item"}],"config":{"token":"config-secret"}}`
	switch scenario {
	case "status-unsupported":
		reply(id, "")
		return noPrompt()
	case "duplicate-server":
		entry += "," + entry
	case "wrong-source":
		entry = strings.Replace(entry, `"source":"dynamic"`, `"source":"user"`, 1)
	case "normalized-tool":
		entry = strings.Replace(entry, "read_item", "read.item", 1)
	case "missing-tool":
		entry = strings.Replace(entry, "read-item", "absent", 1)
	}
	reply(id, `{"mcpServers":[`+entry+`]}`)
	if scenario != "ok" {
		return noPrompt()
	}
	if err := c.expectUserContent(`"initial"`); err != nil {
		return err
	}
	for _, tc := range []struct{ name, want string }{{"read-item", "allow"}, {"read_item", "deny"}, {"READ-ITEM", "deny"}} {
		c.emit(fmt.Sprintf(`{"type":"control_request","request_id":%q,"request":{"subtype":"can_use_tool","tool_name":%q,"input":{}}}`, tc.name, "mcp__fixture__"+tc.name))
		if _, err := c.response(tc.name, tc.want); err != nil {
			return err
		}
	}
	c.emit(resultFrame)
	return noPrompt()
}
