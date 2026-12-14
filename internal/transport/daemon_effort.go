package transport

import (
	"context"
	"errors"

	"agentd.dev/agentd/internal/core"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
)

func (s *DaemonServer) SetReasoningEffort(ctx context.Context, req *connect.Request[pb.SetReasoningEffortRequest]) (*connect.Response[pb.SetReasoningEffortResponse], error) {
	r := req.Msg
	res, err := s.kernel.SetReasoningEffort(ctx, r.GetRunId(), r.GetCommandId(), r.GetReasoningEffort())
	if err != nil {
		code := connect.CodeFailedPrecondition
		if errors.Is(err, core.ErrInvalidSessionRequest) {
			code = connect.CodeInvalidArgument
		}
		return nil, connect.NewError(code, err)
	}
	return connect.NewResponse(&pb.SetReasoningEffortResponse{Result: res}), nil
}
