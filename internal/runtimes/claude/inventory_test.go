package claude

import (
	"bufio"
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"agentd.dev/agentd/internal/runtimes"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestClaudeInventoryCommands(t *testing.T) {
	var sent bytes.Buffer
	responses := `{"type":"control_response","response":{"subtype":"success","request_id":"` + probeInitializeID + `","response":{"commands":[{"name":"test","description":"private"}]}}}
{"type":"control_response","response":{"subtype":"success","request_id":"` + mcpStatusIDPrefix + `inventory","response":{"mcpServers":[{"name":"server","status":"connected","tools":[{"name":"query"}]},{"name":"pending","status":"pending"}]}}}
`
	inv := runtimes.UnsupportedInventory("claude")
	collectClaudeInventory(inv, probeWire{json.NewEncoder(&sent), bufio.NewReader(strings.NewReader(responses))})
	if len(inv.Commands.Entries) != 1 || inv.Commands.Entries[0].Name != "test" || len(inv.McpServers.Entries) != 2 || len(inv.Tools.Entries) != 1 || inv.Tools.Entries[0].Server != "server" || inv.Tools.State != pb.InventoryState_INVENTORY_STATE_PARTIAL || strings.Contains(inv.String(), "private") {
		t.Fatal(inv)
	}
	if strings.Contains(sent.String(), `"type":"user"`) {
		t.Fatal("prompt issued")
	}
}

func TestNativeClaudeInventory(t *testing.T) {
	path := os.Getenv("AGENTD_TEST_NATIVE_CLAUDE")
	if path == "" {
		t.Skip("set AGENTD_TEST_NATIVE_CLAUDE to test Claude inventories")
	}
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	t.Setenv("CLAUDE_CONFIG_DIR", filepath.Join(home, ".claude"))
	t.Setenv("ANTHROPIC_API_KEY", "fixture")
	t.Setenv("ANTHROPIC_BASE_URL", "http://127.0.0.1:1")
	for _, k := range []string{"ANTHROPIC_AUTH_TOKEN", "CLAUDE_CODE_OAUTH_TOKEN", "ANTHROPIC_CUSTOM_HEADERS", "CLAUDE_CODE_USE_BEDROCK", "CLAUDE_CODE_USE_VERTEX", "CLAUDE_CODE_USE_FOUNDRY"} {
		t.Setenv(k, "")
	}
	cwd := t.TempDir()
	dir := filepath.Join(cwd, ".claude", "skills", "inventory-sample")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "SKILL.md"), []byte("---\nname: inventory-sample\ndescription: fixture\n---\nnotes"), 0600); err != nil {
		t.Fatal(err)
	}
	inv, err := New(path).Inventory(t.Context(), cwd)
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range inv.Commands.Entries {
		if item.Name == "inventory-sample" && inv.Skills.State == pb.InventoryState_INVENTORY_STATE_UNSUPPORTED && inv.McpServers.State == pb.InventoryState_INVENTORY_STATE_AVAILABLE {
			return
		}
	}
	t.Fatal(inv)
}
