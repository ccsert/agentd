package transport

import (
	"context"
	"errors"

	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
)

func (s *DaemonServer) PushRunWorkspace(ctx context.Context, req *connect.Request[pb.PushRunWorkspaceRequest]) (*connect.Response[pb.PushRunWorkspaceResponse], error) {
	// The outer bearer middleware authenticates the local operator. A daemon
	// with local authentication turned off must never expose this capability.
	if _, scoped := requestScope(ctx); scoped || s.localAuthToken == "" {
		return nil, connect.NewError(connect.CodePermissionDenied, errors.New("workspace push requires local operator authentication"))
	}
	result, err := s.kernel.PushRunWorkspace(ctx, req.Msg)
	switch {
	case err == nil:
		return connect.NewResponse(result), nil
	case errors.Is(err, spi.ErrRepoCredentialScope), errors.Is(err, spi.ErrRepoCredentialExpired), errors.Is(err, spi.ErrRepoCredentialNotFound):
		return nil, connect.NewError(connect.CodePermissionDenied, err)
	case errors.Is(err, spi.ErrRepoPushSource), errors.Is(err, core.ErrKernelStopping):
		return nil, connect.NewError(connect.CodeFailedPrecondition, err)
	case errors.Is(err, spi.ErrRepoPushUnconfirmed):
		return nil, connect.NewError(connect.CodeUnknown, spi.ErrRepoPushUnconfirmed)
	case errors.Is(err, spi.ErrWorkspaceBusy):
		return nil, connect.NewError(connect.CodeAborted, spi.ErrWorkspaceBusy)
	default:
		return nil, workspaceRPCError(err)
	}
}
