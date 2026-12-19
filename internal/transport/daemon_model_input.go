package transport

import (
	"context"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
)

func (s *DaemonServer) DeliverModelInput(ctx context.Context, req *connect.Request[pb.DeliverModelInputRequest]) (*connect.Response[pb.DeliverModelInputResponse], error) {
	r := req.Msg
	res, err := s.kernel.DeliverModelInput(ctx, r.GetRunId(), r.GetCommandId(), r.GetSender(), r.GetInput(), r.GetTurnModel())
	if err != nil {
		return nil, deliveryRPCError(err)
	}
	return connect.NewResponse(&pb.DeliverModelInputResponse{Result: res}), nil
}
