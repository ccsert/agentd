package acp

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"agentd.dev/agentd/internal/runtimes"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestOpenCodeInventory(t *testing.T) {
	const partial = pb.InventoryState_INVENTORY_STATE_PARTIAL
	const unsupported = pb.InventoryState_INVENTORY_STATE_UNSUPPORTED
	inv := runtimes.UnsupportedInventory("opencode")
	openCodeInventory(inv, "opencode v2.5.1", fixtureNativeProbe(map[string]string{
		"skill.list":   `{"data":[{"id":"test","name":"Test display","content":"sensitive"},{"id":"test"}]}`,
		"command.list": `{"data":[]}`,
		"mcp.list":     `{"data":[{"name":"lab","url":"sensitive"}]}`,
	}))
	if inv.Skills.State != partial || len(inv.Skills.Entries) != 1 || inv.Skills.Entries[0].Name != "test" || inv.Commands.State != partial || len(inv.Commands.Entries) != 0 || inv.McpServers.State != partial || len(inv.McpServers.Entries) != 1 || inv.Tools.State != unsupported || strings.Contains(inv.String(), "sensitive") {
		t.Fatal(inv)
	}
	inv = runtimes.UnsupportedInventory("opencode")
	openCodeInventory(inv, "1.19.5", fixtureNativeProbe(map[string]string{"debug skill": `[{"name":"example"}]`}))
	if inv.Skills.State != pb.InventoryState_INVENTORY_STATE_AVAILABLE || len(inv.Skills.Entries) != 1 || inv.Commands.State != unsupported {
		t.Fatal(inv)
	}
	for _, s := range []string{"", `{"data":null}`, `{"data":{}}`, `{"error":"failed"}`} {
		if openCodeEntries(nativeReply{raw: []byte(s)}, true, false).State != pb.InventoryState_INVENTORY_STATE_FAILED {
			t.Fatalf("bad inventory accepted: %s", s)
		}
	}
}

func TestNativeOpenCodeInventory(t *testing.T) {
	cli := os.Getenv("AGENTD_TEST_NATIVE_OPENCODE")
	if cli == "" {
		t.Skip("set AGENTD_TEST_NATIVE_OPENCODE to the OpenCode v2 executable")
	}
	home := setupDiscoveryHome(t)
	for _, name := range []string{"XDG_CACHE_HOME", "XDG_CONFIG_HOME", "XDG_DATA_HOME", "XDG_STATE_HOME", "TMPDIR"} {
		t.Setenv(name, home)
	}
	t.Setenv("OPENCODE_DISABLE_DEFAULT_PLUGINS", "1")
	d := New(Spec{ID: "opencode", Source: "builtin", Executable: cli, EnvAllowlist: []string{"OPENCODE_DISABLE_DEFAULT_PLUGINS"}})
	cwd := t.TempDir()
	dir := filepath.Join(cwd, ".claude", "skills", "inventory-sample")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "SKILL.md"), []byte("---\nname: inventory-sample\ndescription: fixture\n---\nnotes"), 0600); err != nil {
		t.Fatal(err)
	}
	inv, err := d.Inventory(t.Context(), cwd)
	if err != nil {
		t.Fatal(err)
	}
	for _, section := range []*pb.InventorySection{inv.Skills, inv.Commands, inv.McpServers} {
		if section.State != pb.InventoryState_INVENTORY_STATE_PARTIAL {
			t.Fatal(inv)
		}
	}
	found := false
	for _, skill := range inv.Skills.Entries {
		if skill.Name == "inventory-sample" {
			found = true
		}
	}
	if !found || len(inv.Commands.Entries) == 0 {
		t.Fatal("fixture not visible on private process")
	}
	t.Logf("partial catalog: skills=%d commands=%d mcp=%d", len(inv.Skills.Entries), len(inv.Commands.Entries), len(inv.McpServers.Entries))
}

func TestOpenCodeInventoryAddress(t *testing.T) {
	for _, s := range []string{"http://127.0.0.1:0", "http://127.0.0.1:90000", "http://127.0.0.1:123/x", "http://localhost:88", "http://127.0.0.1:33@host"} {
		if inventoryLoopback(s) {
			t.Fatalf("accepted %q", s)
		}
	}
	if !inventoryLoopback("http://127.0.0.1:45211") {
		t.Fatal("rejected private listener")
	}
}
