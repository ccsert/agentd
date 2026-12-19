package transport

import (
	"context"
	"errors"

	"agentd.dev/agentd/internal/core"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
)

func (s *DaemonServer) UpdateQueuedInput(ctx context.Context, req *connect.Request[pb.UpdateQueuedInputRequest]) (*connect.Response[pb.UpdateQueuedInputResponse], error) {
	if _, scoped := requestScope(ctx); scoped || s.localAuthToken == "" {
		return nil, connect.NewError(connect.CodePermissionDenied, errors.New("local operator access required"))
	}
	result, err := s.kernel.UpdateQueuedInput(ctx, req.Msg)
	if errors.Is(err, core.ErrInvalidSessionRequest) {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	return connect.NewResponse(&pb.UpdateQueuedInputResponse{Result: result}), nil
}
