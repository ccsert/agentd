package transport

import (
	"context"
	"errors"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"
)

func (s *DaemonServer) WithPluginManager(mgr spi.PluginManager) *DaemonServer {
	s.pluginManager = mgr
	return s
}

func requiresPluginBearer(path string) bool {
	return path == agentdv1connect.DaemonServiceListPluginsProcedure ||
		path == agentdv1connect.DaemonServiceReloadPluginsProcedure
}

func (s *DaemonServer) ListPlugins(ctx context.Context, _ *connect.Request[pb.ListPluginsRequest]) (*connect.Response[pb.ListPluginsResponse], error) {
	if s.pluginManager == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("plugin manager is not configured"))
	}
	resp, err := s.pluginManager.ListPlugins(ctx)
	if err != nil {
		return nil, err
	}
	if resp == nil {
		return nil, connect.NewError(connect.CodeInternal, errors.New("plugin manager returned an empty response"))
	}
	resp = proto.CloneOf(resp)
	sanitizePluginStatuses(resp.GetPlugins())
	return connect.NewResponse(resp), nil
}

func (s *DaemonServer) ReloadPlugins(ctx context.Context, req *connect.Request[pb.ReloadPluginsRequest]) (*connect.Response[pb.ReloadPluginsResponse], error) {
	if s.pluginManager == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("plugin manager is not configured"))
	}
	resp, err := s.pluginManager.ReloadPlugins(ctx, req.Msg)
	if err != nil {
		return nil, err
	}
	if resp == nil {
		return nil, connect.NewError(connect.CodeInternal, errors.New("plugin manager returned an empty response"))
	}
	resp = proto.CloneOf(resp)
	sanitizePluginStatuses(resp.GetPlugins())
	if len(resp.GetReloaded()) > 0 {
		s.events.publish(ctx, spi.Event{Kind: spi.EventPluginReloaded, OccurredAt: time.Now()})
	}
	return connect.NewResponse(resp), nil
}

func sanitizePluginStatuses(plugins []*pb.PluginRuntimeStatus) {
	for _, plugin := range plugins {
		for _, option := range plugin.GetOptions() {
			if option.GetSecret() {
				option.Value = ""
			}
		}
		for _, schema := range plugin.GetOptionSchemas() {
			if schema.GetSecret() {
				schema.DefaultValue = ""
				schema.AllowedValues = nil
			}
		}
	}
}
