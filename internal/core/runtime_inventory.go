package core

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

// GetRuntimeInventory is explicit and local. It never participates in heartbeats.
func (k *Kernel) GetRuntimeInventory(ctx context.Context, req *pb.GetRuntimeInventoryRequest) (*pb.RuntimeInventory, error) {
	id := strings.TrimSpace(req.GetRuntimeId())
	if id == "" {
		return nil, fmt.Errorf("%w: runtime_id is required", ErrInvalidSessionRequest)
	}
	d, ok := k.runtimes.Get(id)
	if !ok {
		return nil, ErrRuntimeNotRegistered
	}
	reader, ok := d.(spi.RuntimeInventoryReader)
	if !ok {
		return inventorySnapshot(id, nil), nil
	}
	cwd := req.GetCwd()
	if cwd == "" {
		if root := k.scratchDir(); root != "" {
			if err := os.MkdirAll(root, 0o700); err != nil {
				return nil, err
			}
			if err := privateScratchDir(root); err != nil {
				return nil, err
			}
		}
		dir, err := os.MkdirTemp(k.scratchDir(), "inventory-")
		if err != nil {
			return nil, err
		}
		defer os.RemoveAll(dir)
		cwd = dir
	} else {
		if !filepath.IsAbs(cwd) {
			return nil, fmt.Errorf("%w: cwd must be absolute", ErrInvalidSessionRequest)
		}
		resolved, err := filepath.EvalSymlinks(cwd)
		if err != nil {
			return nil, fmt.Errorf("%w: cannot resolve cwd", ErrInvalidSessionRequest)
		}
		info, err := os.Stat(resolved)
		if err != nil || !info.IsDir() {
			return nil, fmt.Errorf("%w: cwd must be a directory", ErrInvalidSessionRequest)
		}
		roots := k.storage.snapshots.allowedWorkspaceRoots
		permitted := len(roots) == 0
		for _, root := range roots {
			if root != "" && pathWithin(artifactPathKey(root), resolved) {
				permitted = true
				break
			}
		}
		if !permitted {
			return nil, policyRejected("inventory directory outside allowed workspace roots")
		}
		cwd = resolved
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	got, err := reader.Inventory(ctx, cwd)
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if err != nil || got == nil {
		return nil, errors.New("runtime inventory unavailable")
	}
	return inventorySnapshot(id, got), nil
}

func inventorySnapshot(id string, in *pb.RuntimeInventory) *pb.RuntimeInventory {
	return &pb.RuntimeInventory{RuntimeId: id, Skills: inventorySection(in.GetSkills()), Commands: inventorySection(in.GetCommands()), McpServers: inventorySection(in.GetMcpServers()), Tools: inventorySection(in.GetTools())}
}

func inventorySection(in *pb.InventorySection) *pb.InventorySection {
	out := &pb.InventorySection{State: in.GetState()}
	switch out.State {
	case pb.InventoryState_INVENTORY_STATE_FAILED:
		return out
	case pb.InventoryState_INVENTORY_STATE_AVAILABLE, pb.InventoryState_INVENTORY_STATE_PARTIAL:
	default:
		out.State = pb.InventoryState_INVENTORY_STATE_UNSUPPORTED
		return out
	}
	valid := func(s string) bool {
		return len(s) <= 256 && utf8.ValidString(s) && strings.IndexFunc(s, unicode.IsControl) < 0
	}
	for i, e := range in.GetEntries() {
		if i >= 512 {
			out.State = pb.InventoryState_INVENTORY_STATE_PARTIAL
			break
		}
		if strings.TrimSpace(e.GetName()) == "" || !valid(e.Name) || !valid(e.Server) || !valid(e.Version) {
			out.State = pb.InventoryState_INVENTORY_STATE_PARTIAL
			continue
		}
		out.Entries = append(out.Entries, &pb.InventoryEntry{Name: e.Name, Server: e.Server, Version: e.Version})
	}
	return out
}
