package cli_test

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
)

type inventoryDaemon struct {
	sessionsDaemon
	supported bool
}

func (d *inventoryDaemon) GetRuntimeInventory(_ context.Context, r *connect.Request[pb.GetRuntimeInventoryRequest]) (*connect.Response[pb.GetRuntimeInventoryResponse], error) {
	return connect.NewResponse(&pb.GetRuntimeInventoryResponse{Inventory: &pb.RuntimeInventory{RuntimeId: r.Msg.GetRuntimeId(), Skills: &pb.InventorySection{State: pb.InventoryState_INVENTORY_STATE_PARTIAL, Entries: []*pb.InventoryEntry{{Name: filepath.Base(r.Msg.GetCwd())}}}}}), nil
}
func (d *inventoryDaemon) GetRun(context.Context, *connect.Request[pb.GetRunRequest]) (*connect.Response[pb.GetRunResponse], error) {
	return connect.NewResponse(&pb.GetRunResponse{RuntimeId: "example"}), nil
}
func (d *inventoryDaemon) ProbeRuntimes(context.Context, *connect.Request[pb.ProbeRuntimesRequest]) (*connect.Response[pb.ProbeRuntimesResponse], error) {
	return connect.NewResponse(&pb.ProbeRuntimesResponse{Runtimes: []*pb.RuntimeDescriptor{{RuntimeId: "example", Installed: true, Capabilities: &pb.RuntimeCapabilities{SupportsForkAnchor: d.supported}}}}), nil
}
func TestInventoryAndForkCLI(t *testing.T) {
	for _, enabled := range []bool{true, false} {
		d := &inventoryDaemon{supported: enabled}
		d.fork = func(r *pb.ForkRunRequest) *pb.ForkRunResponse {
			if !enabled || r.GetOverrideSpec().GetForkAnchor() != "turn-1" {
				t.Errorf("bad fork %v", r)
			}
			return &pb.ForkRunResponse{RunId: "branch"}
		}
		addr := serveCLI(t, d)
		text, _, err := execCLI(t, addr, nil, "fork", "source", "--anchor", "turn-1")
		if enabled && (err != nil || !strings.Contains(text, "branch")) || !enabled && (err == nil || !strings.Contains(err.Error(), "supports_fork_anchor")) {
			t.Fatalf("preflight: %s %v", text, err)
		}
		for _, format := range []string{"--json", "--json=false"} {
			text, _, err = execCLI(t, addr, nil, "runtime", "inventory", "example", "--workdir", "fixture", format)
			if err != nil || !strings.Contains(text, "fixture") || !strings.Contains(text, "PARTIAL") {
				t.Fatalf("inventory: %s %v", text, err)
			}
		}
	}
}
