package spi

import (
	"context"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

// PluginManager exposes operator-facing lifecycle operations to the transport.
type PluginManager interface {
	ListPlugins(ctx context.Context) (*pb.ListPluginsResponse, error)
	ReloadPlugins(ctx context.Context, req *pb.ReloadPluginsRequest) (*pb.ReloadPluginsResponse, error)
}
