package transport

import (
	"context"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
)

func (s *DaemonServer) PrepareRuntime(ctx context.Context, req *connect.Request[pb.PrepareRuntimeRequest]) (*connect.Response[pb.PrepareRuntimeResponse], error) {
	return connect.NewResponse(s.kernel.PrepareRuntimeSpec(ctx, req.Msg)), nil
}
