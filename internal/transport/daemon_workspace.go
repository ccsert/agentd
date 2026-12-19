package transport

import (
	"context"
	"errors"

	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
)

type scopedPrincipalKey struct{}

type scopedAuth struct {
	principal core.ScopedRunPrincipal
	token     string
}

func requestScope(ctx context.Context) (scopedAuth, bool) {
	auth, ok := ctx.Value(scopedPrincipalKey{}).(scopedAuth)
	return auth, ok
}

func workspaceRPCError(err error) error {
	var policy *core.PolicyError
	switch {
	case errors.Is(err, core.ErrWorkspaceMaintenance), errors.Is(err, core.ErrWorkspacePrecondition):
		return connect.NewError(connect.CodeFailedPrecondition, err)
	case errors.Is(err, core.ErrIdempotencyConflict):
		return connect.NewError(connect.CodeAlreadyExists, err)
	case errors.Is(err, spi.ErrRunNotFound), errors.Is(err, spi.ErrWorkspaceSnapshotNotFound):
		return connect.NewError(connect.CodeNotFound, err)
	case errors.Is(err, context.Canceled):
		return connect.NewError(connect.CodeCanceled, err)
	case errors.Is(err, context.DeadlineExceeded):
		return connect.NewError(connect.CodeDeadlineExceeded, err)
	case errors.Is(err, core.ErrInvalidSessionRequest):
		return connect.NewError(connect.CodeInvalidArgument, err)
	case errors.Is(err, core.ErrMaxConcurrentRuns):
		return connect.NewError(connect.CodeResourceExhausted, err)
	case errors.As(err, &policy):
		switch policy.Code {
		case pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION:
			return connect.NewError(connect.CodeUnimplemented, err)
		case pb.FailureCode_FAILURE_CODE_POLICY_REJECTED:
			return connect.NewError(connect.CodePermissionDenied, err)
		}
	}
	return connect.NewError(connect.CodeInternal, err)
}

func (s *DaemonServer) GetRunDiff(ctx context.Context, req *connect.Request[pb.GetRunDiffRequest]) (*connect.Response[pb.GetRunDiffResponse], error) {
	var result *pb.GetRunDiffResponse
	var err error
	if scope, ok := requestScope(ctx); ok {
		result, err = s.kernel.ScopedRunDiff(ctx, scope.principal, req.Msg)
	} else {
		result, err = s.kernel.GetRunDiff(ctx, req.Msg)
	}
	if err != nil {
		return nil, workspaceRPCError(err)
	}
	return connect.NewResponse(result), nil
}

func (s *DaemonServer) CheckMergeWorkspaces(ctx context.Context, req *connect.Request[pb.CheckMergeWorkspacesRequest]) (*connect.Response[pb.CheckMergeWorkspacesResponse], error) {
	result, err := s.kernel.CheckMergeWorkspaces(ctx, req.Msg)
	if err != nil {
		return nil, workspaceRPCError(err)
	}
	return connect.NewResponse(result), nil
}

func (s *DaemonServer) ListSiblingRuns(ctx context.Context, req *connect.Request[pb.ListSiblingRunsRequest]) (*connect.Response[pb.ListSiblingRunsResponse], error) {
	msg := req.Msg
	if scope, ok := requestScope(ctx); ok {
		if (msg.GetWorkspaceGroup() != "" && msg.GetWorkspaceGroup() != scope.principal.WorkspaceGroup) ||
			(msg.GetRunId() != "" && msg.GetRunId() != scope.principal.RunID) {
			return nil, connect.NewError(connect.CodePermissionDenied, errors.New("request is outside the caller's sibling scope"))
		}
		msg = &pb.ListSiblingRunsRequest{RunId: scope.principal.RunID, WorkspaceGroup: scope.principal.WorkspaceGroup, Limit: msg.GetLimit(), Cursor: msg.GetCursor()}
	}
	result, err := s.kernel.ListSiblingRuns(ctx, msg)
	if err != nil {
		return nil, workspaceRPCError(err)
	}
	return connect.NewResponse(result), nil
}

func (s *DaemonServer) ApplyWorkspaceMerge(ctx context.Context, req *connect.Request[pb.ApplyWorkspaceMergeRequest]) (*connect.Response[pb.ApplyWorkspaceMergeResponse], error) {
	if _, ok := requestScope(ctx); ok {
		return nil, connect.NewError(connect.CodePermissionDenied, errors.New("RPC is outside the run token scope"))
	}
	if s.grants != nil {
		ctx = spi.WithWorkspaceSourcePolicy(ctx, s.grants.allowed)
	}
	result, err := s.kernel.ApplyWorkspaceMerge(ctx, req.Msg)
	if err != nil {
		return nil, workspaceRPCError(err)
	}
	return connect.NewResponse(result), nil
}

func (s *DaemonServer) CleanupRunWorkspace(ctx context.Context, req *connect.Request[pb.CleanupRunWorkspaceRequest]) (*connect.Response[pb.CleanupRunWorkspaceResponse], error) {
	if _, ok := requestScope(ctx); ok {
		return nil, connect.NewError(connect.CodePermissionDenied, errors.New("RPC is outside the run token scope"))
	}
	result, err := s.kernel.CleanupRunWorkspace(ctx, req.Msg)
	if err != nil {
		return nil, workspaceRPCError(err)
	}
	return connect.NewResponse(result), nil
}

func (s *DaemonServer) RunGC(ctx context.Context, req *connect.Request[pb.RunGCRequest]) (*connect.Response[pb.RunGCResponse], error) {
	if _, ok := requestScope(ctx); ok {
		return nil, connect.NewError(connect.CodePermissionDenied, errors.New("RPC is outside the run token scope"))
	}
	result, err := s.kernel.RunGC(ctx, req.Msg)
	if err != nil {
		return nil, workspaceRPCError(err)
	}
	return connect.NewResponse(result), nil
}
