package acp

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"agentd.dev/agentd/internal/procgroup"
	"agentd.dev/agentd/internal/runtimes"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func (d *Driver) Inventory(ctx context.Context, cwd string) (*pb.RuntimeInventory, error) {
	inv := runtimes.UnsupportedInventory(d.ID())
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if d.ID() != "opencode" || d.Source() != "builtin" {
		return inv, nil
	}
	if !filepath.IsAbs(cwd) {
		return nil, errors.New("absolute inventory directory required")
	}
	ctx, cancel := context.WithTimeout(ctx, 18*time.Second)
	defer cancel()
	path, err := exec.LookPath(d.spec.Executable)
	if err != nil {
		return nil, errors.New("OpenCode executable unavailable")
	}
	version := d.probeVersion(ctx, path)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	probe := func(args ...string) nativeReply { return d.nativeCommand(ctx, path, cwd, nil, args...) }
	if major, _ := openCodeVersion(version); major == 2 {
		if err := d.withOpenCodeInventoryServer(ctx, path, cwd, func(q nativeProbe) { openCodeInventory(inv, version, q) }); err != nil {
			return nil, err
		}
	} else {
		openCodeInventory(inv, version, probe)
	}
	return inv, ctx.Err()
}

func openCodeInventory(inv *pb.RuntimeInventory, version string, probe nativeProbe) {
	major, _ := openCodeVersion(version)
	switch major {
	case 1:
		inv.Skills = openCodeEntries(probe("debug", "skill"), false, false)
	case 2:
		// The first catalog read activates workspace plugins. Use the same
		// private process for all subsequent reads. No API guarantees that every
		// source has finished loading, so even non-empty snapshots remain partial.
		probe("skill.list")
		inv.Commands = openCodeEntries(probe("command.list"), true, false)
		inv.McpServers = openCodeEntries(probe("mcp.list"), true, false)
		inv.Skills = openCodeEntries(probe("skill.list"), true, true)
	}
}

func openCodeEntries(result nativeReply, wrapped, skillID bool) *pb.InventorySection {
	failed := &pb.InventorySection{State: pb.InventoryState_INVENTORY_STATE_FAILED}
	if result.failure() != 0 {
		return failed
	}
	var entries []json.RawMessage
	if wrapped {
		var envelope struct{ Data []json.RawMessage }
		if json.Unmarshal(result.raw, &envelope) != nil {
			return failed
		}
		entries = envelope.Data
	} else if json.Unmarshal(result.raw, &entries) != nil {
		return failed
	}
	if entries == nil {
		return failed
	}
	rows := runtimes.InventoryRows{Partial: wrapped}
	for _, raw := range entries {
		var item struct{ ID, Name string }
		if json.Unmarshal(raw, &item) != nil {
			rows.Partial = true
			continue
		}
		name := item.Name
		if skillID || name == "" {
			name = item.ID
		}
		rows.Add(name, "", "")
	}
	return rows.Section()
}

// The CLI owns both endpoints. Use a private stdio lifetime and a fresh
// process-local password, never an attached or registered background server.
func (d *Driver) withOpenCodeInventoryServer(ctx context.Context, path, cwd string, read func(nativeProbe)) error {
	env := []string{"OPENCODE_PASSWORD=" + rand.Text(), "OPENCODE_DISABLE_AUTOUPDATE=1", "OPENCODE_DISABLE_MODELS_FETCH=1", "NO_PROXY=127.0.0.1", "no_proxy=127.0.0.1"}
	cmd := exec.CommandContext(ctx, path, "serve", "--stdio", "--hostname", "127.0.0.1", "--port", "0")
	cmd.Dir = cwd
	cmd.Env = append(d.probeEnvironment(cmd.Environ()), env...)
	procgroup.Configure(cmd)
	cmd.Cancel = nil
	failed := errors.New("private OpenCode inventory service unavailable")
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return failed
	}
	defer stdin.Close()
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return failed
	}
	defer stdout.Close()
	if cmd.Start() != nil {
		return failed
	}
	var cleanup pb.CleanupState
	terminate := sync.OnceFunc(func() {
		stdin.Close()
		cleanup = procgroup.Terminate(cmd, 100*time.Millisecond)
		stdout.Close()
	})
	ready := false
	if procgroup.Assign(cmd) == nil {
		stop := context.AfterFunc(ctx, terminate)
		var greeting struct{ URL string }
		if json.NewDecoder(io.LimitReader(stdout, 4096)).Decode(&greeting) == nil && inventoryLoopback(greeting.URL) {
			ready = true
			read(func(args ...string) nativeReply {
				if ctx.Err() != nil {
					return probeFailure(ctx)
				}
				return d.nativeCommand(ctx, path, cwd, env, "api", "--server", greeting.URL, args[0])
			})
		}
		stop()
	}
	terminate()
	_ = cmd.Wait()
	if procgroup.ConfirmAfterWait(cmd, cleanup) != pb.CleanupState_CLEANUP_STATE_CONFIRMED {
		return errors.New("OpenCode inventory cleanup not confirmed")
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if !ready {
		return failed
	}
	return nil
}

func inventoryLoopback(url string) bool {
	suffix, ok := strings.CutPrefix(url, "http://127.0.0.1:")
	port, err := strconv.ParseUint(suffix, 10, 16)
	return ok && err == nil && port > 0
}
