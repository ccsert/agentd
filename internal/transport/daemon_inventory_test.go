package transport

import (
	"net/http/httptest"
	"testing"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
)

type inventoryFixture struct{ spi.RuntimeDriver }

func (inventoryFixture) ID() string { return "fixture" }
func TestRuntimeDiscoveryRPC(t *testing.T) {
	_, k, _ := hybridFixture(t)
	k.Runtimes().MustRegister(inventoryFixture{})
	_, handler := agentdv1connect.NewDaemonServiceHandler(NewDaemonServer(config.Config{}, "local", k))
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	client := agentdv1connect.NewDaemonServiceClient(server.Client(), server.URL)
	ctx := t.Context()
	for id, code := range map[string]connect.Code{"": connect.CodeInvalidArgument, "absent": connect.CodeNotFound} {
		_, err := client.GetRuntimeInventory(ctx, connect.NewRequest(&pb.GetRuntimeInventoryRequest{RuntimeId: id}))
		if connect.CodeOf(err) != code {
			t.Fatalf("%s: %v", id, err)
		}
	}
	got, err := client.GetRuntimeInventory(ctx, connect.NewRequest(&pb.GetRuntimeInventoryRequest{RuntimeId: "fixture"}))
	if err != nil || got.Msg.GetInventory().GetTools().GetState() != pb.InventoryState_INVENTORY_STATE_UNSUPPORTED {
		t.Fatalf("unexpected capability: %v %v", got, err)
	}
	_, err = client.SetReasoningEffort(ctx, connect.NewRequest(&pb.SetReasoningEffortRequest{}))
	if connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("invalid effort request: %v", err)
	}
}
