package transport

import (
	"context"
	"errors"

	"agentd.dev/agentd/internal/core"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
)

func (s *DaemonServer) InterruptTurn(ctx context.Context, req *connect.Request[pb.InterruptTurnRequest]) (*connect.Response[pb.InterruptTurnResponse], error) {
	r := req.Msg
	res, err := s.kernel.InterruptTurn(ctx, r.RunId, r.CommandId, r.StreamId, r.AfterSeq)
	if err != nil {
		if errors.Is(err, core.ErrInvalidSessionRequest) {
			return nil, connect.NewError(connect.CodeInvalidArgument, err)
		}
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	return connect.NewResponse(&pb.InterruptTurnResponse{Result: res}), nil
}
