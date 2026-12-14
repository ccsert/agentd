package claude

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"os/exec"
	"path/filepath"
	"sync"
	"time"

	"agentd.dev/agentd/internal/procgroup"
	"agentd.dev/agentd/internal/runtimes"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

// Inventory only uses control requests. Claude exposes skill commands in
// initialize, but does not reliably distinguish them from other commands.
func (d *Driver) Inventory(ctx context.Context, cwd string) (*pb.RuntimeInventory, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !filepath.IsAbs(cwd) {
		return nil, errors.New("absolute inventory directory required")
	}
	inv := runtimes.UnsupportedInventory(d.ID())
	for _, section := range []*pb.InventorySection{inv.Commands, inv.McpServers, inv.Tools} {
		section.State = pb.InventoryState_INVENTORY_STATE_FAILED
	}
	path, err := exec.LookPath(d.executable)
	if err != nil {
		return inv, nil
	}
	ctx, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	cmd := d.newCommand(ctx, path, "-p", "--output-format", "stream-json", "--input-format", "stream-json", "--verbose", "--permission-prompts", "none", "--no-session-persistence")
	cmd.Dir = cwd
	cmd.Env = append(cmd.Environ(), "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC=1", "DISABLE_AUTOUPDATER=1")
	procgroup.Configure(cmd)
	cmd.Cancel = nil
	input, err := cmd.StdinPipe()
	if err != nil {
		return inv, ctx.Err()
	}
	defer input.Close()
	output, err := cmd.StdoutPipe()
	if err != nil {
		return inv, ctx.Err()
	}
	defer output.Close()
	if err := cmd.Start(); err != nil {
		return inv, ctx.Err()
	}
	var cleanup pb.CleanupState
	terminate := sync.OnceFunc(func() {
		cleanup = procgroup.Terminate(cmd, 0)
		input.Close()
		output.Close()
	})
	if procgroup.Assign(cmd) == nil {
		stop := context.AfterFunc(ctx, terminate)
		collectClaudeInventory(inv, probeWire{json.NewEncoder(input), bufio.NewReader(output)})
		stop()
	}
	terminate()
	_ = cmd.Wait()
	if procgroup.ConfirmAfterWait(cmd, cleanup) != pb.CleanupState_CLEANUP_STATE_CONFIRMED {
		return nil, errors.New("Claude inventory cleanup not confirmed")
	}
	return inv, ctx.Err()
}

func collectClaudeInventory(inv *pb.RuntimeInventory, wire probeWire) {
	var listing struct{ Commands []struct{ Name string } }
	if !wire.call("initialize", probeInitializeID, &listing) {
		return
	}
	if listing.Commands != nil {
		var commands runtimes.InventoryRows
		for _, entry := range listing.Commands {
			commands.Add(entry.Name, "", "")
		}
		inv.Commands = commands.Section()
	}
	var result mcpStatus
	if !wire.call("mcp_status", mcpStatusIDPrefix+"inventory", &result) || result.Servers == nil {
		return
	}
	var servers, tools runtimes.InventoryRows
	for _, entry := range result.Servers {
		servers.Add(entry.Name, "", "")
		if entry.Status == "disabled" {
			continue
		}
		if !runtimes.InventoryID(entry.Name) || entry.Status != "connected" || entry.Tools == nil {
			tools.Partial = true
			continue
		}
		for _, tool := range entry.Tools {
			tools.Add(tool.Name, entry.Name, "")
		}
	}
	inv.McpServers = servers.Section()
	inv.Tools = tools.Section()
}
