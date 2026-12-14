package codex

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func (s *fakeServer) inventoryReply(msg rpcMessage) {
	if s.scenario == "inventory-unsupported" {
		s.send(rpcMessage{ID: msg.ID, Error: &rpcError{Code: -32601, Message: "not supported"}})
		return
	}
	switch msg.Method {
	case "skills/list":
		var args struct{ Cwds []string }
		if json.Unmarshal(msg.Params, &args) != nil || len(args.Cwds) != 1 || !filepath.IsAbs(args.Cwds[0]) {
			s.t.Fatal("missing skill directory")
		}
		skills := []map[string]any{{"name": "fixture", "enabled": true, "path": "/private/location", "description": "never-return"}, {"name": "off", "enabled": false}}
		s.reply(msg.ID, map[string]any{"data": []any{map[string]any{"cwd": args.Cwds[0], "skills": skills, "errors": []any{}}}})
	case "mcpServerStatus/list":
		var args struct {
			Cursor, Detail string
			Limit          int
		}
		if json.Unmarshal(msg.Params, &args) != nil || args.Detail != "toolsAndAuthOnly" || args.Limit != 50 {
			s.t.Fatal("unexpected MCP request")
		}
		name, next := "z", "next"
		if args.Cursor != "" {
			if args.Cursor != "next" {
				s.t.Fatal("wrong cursor")
			}
			name = "a"
			if s.scenario != "inventory-repeat" {
				next = ""
			}
		}
		tool := map[string]any{"name": "lookup", "description": "never-return"}
		row := map[string]any{"name": name, "serverInfo": map[string]string{"version": "1.0"}, "tools": map[string]any{"lookup": tool}}
		if s.scenario == "inventory-partial" && args.Cursor != "" {
			row["toolsError"] = "never-return"
			delete(row, "tools")
		}
		s.reply(msg.ID, map[string]any{"data": []any{row}, "nextCursor": next})
	default:
		s.t.Fatalf("unexpected call %s", msg.Method)
	}
}

func TestCodexInventory(t *testing.T) {
	const available = pb.InventoryState_INVENTORY_STATE_AVAILABLE
	const unsupported = pb.InventoryState_INVENTORY_STATE_UNSUPPORTED
	const partial = pb.InventoryState_INVENTORY_STATE_PARTIAL
	for _, tc := range []struct {
		name                   string
		skills, servers, tools pb.InventoryState
		count                  int
	}{
		{"complete", available, available, available, 2},
		{"repeat", available, partial, partial, 2},
		{"partial", available, available, partial, 1},
		{"unsupported", unsupported, unsupported, unsupported, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := fakeDriver(t, "inventory-"+tc.name)
			inv, err := d.Inventory(t.Context(), t.TempDir())
			if err != nil || inv.GetSkills().GetState() != tc.skills || inv.GetMcpServers().GetState() != tc.servers || inv.GetTools().GetState() != tc.tools || inv.GetCommands().GetState() != unsupported || len(inv.Tools.Entries) != tc.count {
				t.Fatalf("%v: %v", inv, err)
			}
			if tc.count != 0 {
				if len(inv.Skills.Entries) != 1 || inv.Skills.Entries[0].Name != "fixture" || inv.McpServers.Entries[0].Name != "a" || inv.McpServers.Entries[0].Version != "1.0" || inv.Tools.Entries[tc.count-1].Server != "z" {
					t.Fatal(inv)
				}
			}
			if strings.Contains(inv.String(), "never-return") || strings.Contains(inv.String(), "/private/") {
				t.Fatal("leaked metadata")
			}
		})
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := New("absent").Inventory(ctx, t.TempDir()); !errors.Is(err, context.Canceled) {
		t.Fatal("ignored cancellation")
	}
}

func TestNativeCodexInventory(t *testing.T) {
	executable, home := isolateNativeCodex(t)
	skill := filepath.Join(home, "skills", "inventory-sample")
	if err := os.MkdirAll(skill, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(skill, "SKILL.md"), []byte("---\nname: inventory-sample\ndescription: fixture metadata\n---\nsample\n"), 0600); err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	server := mcp.NewServer(&mcp.Implementation{Name: "inventory", Version: "1"}, nil)
	mcp.AddTool(server, &mcp.Tool{Name: "sample", Description: "never execute"}, func(context.Context, *mcp.CallToolRequest, struct{}) (*mcp.CallToolResult, any, error) {
		calls.Add(1)
		return &mcp.CallToolResult{}, nil, nil
	})
	h := httptest.NewServer(mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, nil))
	defer h.Close()
	config := "[mcp_servers.inventory]\nurl = \"" + h.URL + "\"\n"
	if err := os.WriteFile(filepath.Join(home, "config.toml"), []byte(config), 0600); err != nil {
		t.Fatal(err)
	}
	inv, err := New(executable).Inventory(t.Context(), t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	var foundSkill, foundTool bool
	for _, item := range inv.Skills.Entries {
		foundSkill = foundSkill || item.Name == "inventory-sample"
	}
	for _, item := range inv.Tools.Entries {
		foundTool = foundTool || item.Name == "sample" && item.Server == "inventory"
	}
	if !foundSkill || !foundTool || calls.Load() != 0 {
		t.Fatalf("skill %t tool %t calls %d: %v", foundSkill, foundTool, calls.Load(), inv)
	}
	t.Logf("skills=%s mcp=%s tools=%s, calls=%d", inv.Skills.State, inv.McpServers.State, inv.Tools.State, calls.Load())
}
