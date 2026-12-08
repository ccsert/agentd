package transport

import (
	"context"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
)

func (s *DaemonServer) ListManagedArtifacts(ctx context.Context, req *connect.Request[pb.ListManagedArtifactsRequest]) (*connect.Response[pb.ListManagedArtifactsResponse], error) {
	res, err := s.kernel.ListManagedArtifacts(ctx, req.Msg)
	if err != nil {
		return nil, workspaceRPCError(err)
	}
	return connect.NewResponse(res), nil
}

func (s *DaemonServer) CreateWorkspaceSnapshot(ctx context.Context, req *connect.Request[pb.CreateWorkspaceSnapshotRequest]) (*connect.Response[pb.CreateWorkspaceSnapshotResponse], error) {
	res, err := s.kernel.CreateWorkspaceSnapshot(ctx, req.Msg)
	if err != nil {
		return nil, workspaceRPCError(err)
	}
	return connect.NewResponse(res), nil
}

func (s *DaemonServer) RestoreWorkspaceSnapshot(ctx context.Context, req *connect.Request[pb.RestoreWorkspaceSnapshotRequest]) (*connect.Response[pb.RestoreWorkspaceSnapshotResponse], error) {
	res, err := s.kernel.RestoreWorkspaceSnapshot(ctx, req.Msg)
	if err != nil {
		return nil, workspaceRPCError(err)
	}
	return connect.NewResponse(res), nil
}

func (s *DaemonServer) ListWorkspaceSnapshots(ctx context.Context, req *connect.Request[pb.ListWorkspaceSnapshotsRequest]) (*connect.Response[pb.ListWorkspaceSnapshotsResponse], error) {
	res, err := s.kernel.ListWorkspaceSnapshots(ctx, req.Msg)
	if err != nil {
		return nil, workspaceRPCError(err)
	}
	return connect.NewResponse(res), nil
}

func (s *DaemonServer) ExportWorkspaceSnapshot(ctx context.Context, req *connect.Request[pb.ExportWorkspaceSnapshotRequest], stream *connect.ServerStream[pb.ExportWorkspaceSnapshotResponse]) error {
	if err := s.kernel.ExportWorkspaceSnapshot(ctx, req.Msg, stream.Send); err != nil {
		return workspaceRPCError(err)
	}
	return nil
}

func (s *DaemonServer) ImportWorkspaceSnapshot(ctx context.Context, req *connect.Request[pb.ImportWorkspaceSnapshotRequest]) (*connect.Response[pb.ImportWorkspaceSnapshotResponse], error) {
	res, err := s.kernel.ImportWorkspaceSnapshot(ctx, req.Msg)
	if err != nil {
		return nil, workspaceRPCError(err)
	}
	return connect.NewResponse(res), nil
}
