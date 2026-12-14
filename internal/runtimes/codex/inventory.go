package codex

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"agentd.dev/agentd/internal/runtimes"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

// Inventory queries a fresh native app-server. It does not open a thread or
// infer which servers and skills an existing thread was given.
func (d *Driver) Inventory(ctx context.Context, cwd string) (*pb.RuntimeInventory, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !filepath.IsAbs(cwd) {
		return nil, errors.New("absolute inventory directory required")
	}
	ctx, cancel := context.WithTimeout(ctx, 18*time.Second)
	defer cancel()
	inv := runtimes.UnsupportedInventory(d.ID())
	for _, section := range []*pb.InventorySection{inv.Skills, inv.McpServers, inv.Tools} {
		section.State = pb.InventoryState_INVENTORY_STATE_FAILED
	}
	path, err := exec.LookPath(d.executable)
	if err != nil {
		return inv, nil
	}
	s, err := d.spawn(ctx, path, spi.OpenRequest{ResolvedWorkdir: cwd}, nil, "")
	if err != nil {
		return inv, ctx.Err()
	}
	if err = s.initialize(ctx); err == nil {
		skillCtx, cancelSkills := context.WithTimeout(ctx, 5*time.Second)
		inv.Skills = s.skillInventory(skillCtx, cwd)
		cancelSkills()
		inv.McpServers, inv.Tools = s.mcpInventory(ctx)
	}
	if s.Close(context.Background(), true) != pb.CleanupState_CLEANUP_STATE_CONFIRMED {
		return nil, errors.New("Codex inventory cleanup not confirmed")
	}
	return inv, ctx.Err()
}

func inventoryUnavailable(err error) *pb.InventorySection {
	state := pb.InventoryState_INVENTORY_STATE_FAILED
	var rpc *rpcError
	if errors.As(err, &rpc) && rpc.Code == -32601 {
		state = pb.InventoryState_INVENTORY_STATE_UNSUPPORTED
	}
	return &pb.InventorySection{State: state}
}

func (s *session) skillInventory(ctx context.Context, cwd string) *pb.InventorySection {
	var response struct {
		Data []struct {
			Cwd    string
			Errors []json.RawMessage
			Skills []json.RawMessage
		}
	}
	if err := s.call(ctx, "skills/list", struct {
		Cwds []string `json:"cwds"`
	}{[]string{cwd}}, &response); err != nil {
		return inventoryUnavailable(err)
	}
	// Do not mix another project's inventory into the result.
	if len(response.Data) != 1 || response.Data[0].Skills == nil || filepath.Clean(response.Data[0].Cwd) != filepath.Clean(cwd) {
		return inventoryUnavailable(nil)
	}
	section := response.Data[0]
	rows := runtimes.InventoryRows{Partial: len(section.Errors) > 0}
	for _, raw := range section.Skills {
		var skill struct {
			Name    string
			Enabled *bool
		}
		if json.Unmarshal(raw, &skill) != nil || skill.Enabled == nil {
			rows.Partial = true
			continue
		}
		if *skill.Enabled {
			rows.Add(skill.Name, "", "")
		}
	}
	return rows.Section()
}

type mcpInventoryServer struct {
	Name          string
	ServerInfo    *struct{ Version string }
	RuntimeStatus string
	ToolsError    *string
	Tools         map[string]json.RawMessage
}

func (s *mcpInventoryServer) collect(servers, tools *runtimes.InventoryRows) {
	if !runtimes.InventoryID(s.Name) {
		servers.Partial = true
		tools.Partial = true
		return
	}
	version := ""
	if s.ServerInfo != nil {
		version = s.ServerInfo.Version
	}
	servers.Add(s.Name, "", version)
	if s.RuntimeStatus == "disabled" {
		return
	}
	if s.Tools == nil || s.ToolsError != nil || s.RuntimeStatus != "" && s.RuntimeStatus != "connected" {
		tools.Partial = true
	}
	for _, id := range slices.Sorted(maps.Keys(s.Tools)) {
		raw := s.Tools[id]
		var tool struct{ Name string }
		if json.Unmarshal(raw, &tool) != nil || tool.Name != id {
			tools.Partial = true
			continue
		}
		tools.Add(id, s.Name, "")
	}
}

func (s *session) mcpInventory(ctx context.Context) (*pb.InventorySection, *pb.InventorySection) {
	var servers, tools runtimes.InventoryRows
	seen := make(map[string]bool)
	cursor := ""
	for i := range modelPageLimit {
		var page struct {
			Data       []json.RawMessage
			NextCursor json.RawMessage
		}
		err := s.call(ctx, "mcpServerStatus/list", struct {
			Limit  int    `json:"limit"`
			Cursor string `json:"cursor,omitempty"`
			Detail string `json:"detail"`
		}{50, cursor, "toolsAndAuthOnly"}, &page)
		if err != nil || page.Data == nil {
			if i == 0 {
				return inventoryUnavailable(err), inventoryUnavailable(err)
			}
			break
		}
		for _, raw := range page.Data {
			var server mcpInventoryServer
			if json.Unmarshal(raw, &server) != nil {
				servers.Partial = true
				tools.Partial = true
				continue
			}
			server.collect(&servers, &tools)
		}
		var next string
		if len(page.NextCursor) > 0 && json.Unmarshal(page.NextCursor, &next) != nil {
			break
		}
		if next == "" {
			return servers.Section(), tools.Section()
		}
		if seen[next] || strings.TrimSpace(next) == "" || len(next) > 4096 {
			break
		}
		seen[next] = true
		cursor = next
	}
	servers.Partial = true
	tools.Partial = true
	return servers.Section(), tools.Section()
}
