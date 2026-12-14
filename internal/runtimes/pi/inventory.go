package pi

import (
	"context"
	"errors"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"agentd.dev/agentd/internal/runtimes"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

// Discover native skills and prompt commands without loading extensions,
// executing tools or creating persistent sessions.
func (d *Driver) Inventory(ctx context.Context, cwd string) (*pb.RuntimeInventory, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !filepath.IsAbs(cwd) {
		return nil, errors.New("absolute inventory directory required")
	}
	inv := runtimes.UnsupportedInventory(d.ID())
	inv.Skills.State = pb.InventoryState_INVENTORY_STATE_FAILED
	inv.Commands.State = pb.InventoryState_INVENTORY_STATE_FAILED
	path, err := exec.LookPath(d.executable)
	if err != nil {
		return inv, nil
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	s, err := d.spawn(ctx, path, spi.OpenRequest{ResolvedWorkdir: cwd}, []string{"PI_OFFLINE=1"}, "", managedPolicy{}, false,
		"--mode", "rpc", "--no-session", "--no-extensions", "--no-mcp", "--no-context-files", "--no-themes")
	if err != nil {
		return inv, ctx.Err()
	}
	var response struct{ Commands []piInventoryEntry }
	err = s.call(ctx, request{Type: "get_commands"}, nil, &response)
	if s.Close(context.Background(), true) != pb.CleanupState_CLEANUP_STATE_CONFIRMED {
		return nil, errors.New("Pi inventory cleanup not confirmed")
	}
	if err == nil && response.Commands != nil {
		inv.Skills, inv.Commands = piCommands(response.Commands)
	}
	return inv, ctx.Err()
}

type piInventoryEntry struct{ Name, Source string }

func piCommands(list []piInventoryEntry) (*pb.InventorySection, *pb.InventorySection) {
	var skills runtimes.InventoryRows
	// Extension and interactive-only TUI commands are outside this RPC view.
	commands := runtimes.InventoryRows{Partial: true}
	for _, entry := range list {
		commands.Add(entry.Name, "", "")
		if entry.Source == "skill" {
			skills.Add(strings.TrimPrefix(entry.Name, "skill:"), "", "")
		}
	}
	return skills.Section(), commands.Section()
}
