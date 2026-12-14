package transport

import (
	"context"
	"errors"

	"agentd.dev/agentd/internal/core"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
)

func (s *DaemonServer) GetRuntimeInventory(ctx context.Context, req *connect.Request[pb.GetRuntimeInventoryRequest]) (*connect.Response[pb.GetRuntimeInventoryResponse], error) {
	inv, err := s.kernel.GetRuntimeInventory(ctx, req.Msg)
	if err != nil {
		code := connect.CodeUnavailable
		var policy *core.PolicyError
		switch {
		case errors.Is(err, core.ErrInvalidSessionRequest):
			code = connect.CodeInvalidArgument
		case errors.Is(err, core.ErrRuntimeNotRegistered):
			code = connect.CodeNotFound
		case errors.As(err, &policy):
			code = connect.CodePermissionDenied
		case errors.Is(err, context.Canceled):
			code = connect.CodeCanceled
		case errors.Is(err, context.DeadlineExceeded):
			code = connect.CodeDeadlineExceeded
		}
		return nil, connect.NewError(code, err)
	}
	return connect.NewResponse(&pb.GetRuntimeInventoryResponse{Inventory: inv}), nil
}
