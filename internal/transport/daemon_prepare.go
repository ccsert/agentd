package transport

import (
	"context"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
)

func (s *DaemonServer) PrepareRuntime(ctx context.Context, req *connect.Request[pb.PrepareRuntimeRequest]) (*connect.Response[pb.PrepareRuntimeResponse], error) {
	return connect.NewResponse(&pb.PrepareRuntimeResponse{Accepted: s.kernel.PrepareRuntime(ctx, req.Msg.RuntimeId)}), nil
}
