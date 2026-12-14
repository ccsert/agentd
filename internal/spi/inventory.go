package spi

import (
	"context"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

// RuntimeInventoryReader probes an independent directory-scoped catalog.
// Implementations must honor cancellation and never send a prompt.
type RuntimeInventoryReader interface {
	Inventory(ctx context.Context, cwd string) (*pb.RuntimeInventory, error)
}
