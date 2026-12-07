// SPDX-License-Identifier: Apache-2.0

package driverkit

import (
	"context"
	"errors"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	goplugin "github.com/hashicorp/go-plugin"
	"google.golang.org/grpc"
)

const Version = "0.1.0"

type driverPlugin struct {
	goplugin.NetRPCUnsupportedPlugin
	server agentdv1.DriverPluginServiceServer
}

func (p driverPlugin) GRPCServer(_ *goplugin.GRPCBroker, server *grpc.Server) error {
	agentdv1.RegisterDriverPluginServiceServer(server, p.server)
	return nil
}

func (driverPlugin) GRPCClient(context.Context, *goplugin.GRPCBroker, *grpc.ClientConn) (any, error) {
	return nil, errors.New("starter kit provides only the server side")
}

func Serve(server agentdv1.DriverPluginServiceServer) {
	goplugin.Serve(&goplugin.ServeConfig{
		HandshakeConfig: goplugin.HandshakeConfig{
			ProtocolVersion:  1,
			MagicCookieKey:   "AGENTD_DRIVER_PLUGIN",
			MagicCookieValue: "agentd-v1-driver-spi",
		},
		Plugins:    goplugin.PluginSet{"agentd_driver": driverPlugin{server: server}},
		GRPCServer: goplugin.DefaultGRPCServer,
	})
}

func Manifest(id string) *agentdv1.GetPluginManifestResponse {
	return &agentdv1.GetPluginManifestResponse{
		PluginName: id, PluginVersion: Version, ApiVersion: "1", RuntimeIds: []string{id},
	}
}
