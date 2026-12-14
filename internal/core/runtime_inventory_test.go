package core_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

type inventoryReader struct {
	fakeDriver
	cwd string
}

func (d *inventoryReader) Inventory(ctx context.Context, cwd string) (*pb.RuntimeInventory, error) {
	d.cwd = cwd
	return &pb.RuntimeInventory{RuntimeId: "other", Skills: &pb.InventorySection{State: pb.InventoryState_INVENTORY_STATE_AVAILABLE, Entries: []*pb.InventoryEntry{{Name: "review"}, {Name: "bad\nrow"}}}, Tools: &pb.InventorySection{State: pb.InventoryState_INVENTORY_STATE_AVAILABLE}}, nil
}
func TestDirectoryInventory(t *testing.T) {
	reg := spi.NewRuntimeRegistry()
	d := &inventoryReader{}
	reg.MustRegister(d)
	dir := t.TempDir()
	k := core.NewKernel(reg, nil, nil, nil).WithStorage(core.StorageConfig{ScratchDir: filepath.Join(t.TempDir(), "new-profile", "tmp"), AllowedWorkspaceRoots: []string{dir}})
	req := &pb.GetRuntimeInventoryRequest{RuntimeId: "fake"}
	inv, err := k.GetRuntimeInventory(t.Context(), req)
	if err != nil || inv.RuntimeId != "fake" || inv.Skills.State != pb.InventoryState_INVENTORY_STATE_PARTIAL || len(inv.Skills.Entries) != 1 || inv.Tools.State != pb.InventoryState_INVENTORY_STATE_AVAILABLE || inv.Commands.State != pb.InventoryState_INVENTORY_STATE_UNSUPPORTED {
		t.Fatalf("inventory=%v err=%v", inv, err)
	}
	if _, err = os.Stat(d.cwd); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("temporary directory retained")
	}
	req.Cwd = dir
	if _, err = k.GetRuntimeInventory(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	outside := t.TempDir()
	for _, path := range []string{"relative", outside, filepath.Join(dir, "missing")} {
		req.Cwd = path
		if _, err = k.GetRuntimeInventory(t.Context(), req); err == nil {
			t.Errorf("accepted %s", path)
		}
	}
	link := filepath.Join(dir, "outside")
	if os.Symlink(outside, link) == nil {
		req.Cwd = link
		if _, err = k.GetRuntimeInventory(t.Context(), req); err == nil {
			t.Error("accepted outside link")
		}
	}
}
