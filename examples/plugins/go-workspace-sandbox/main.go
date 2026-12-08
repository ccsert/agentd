// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"log"
	"os"
	"path/filepath"

	"agentd.dev/agentd/examples/plugins/internal/driverkit"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const driverName = "sandbox-dir"

type sandboxServer struct {
	pb.UnimplementedWorkspacePluginServiceServer
	root *os.Root
}

func main() {
	base := os.Getenv("AGENTD_SANDBOX_ROOT")
	if base == "" {
		base = filepath.Join(os.TempDir(), "agentd-sandbox-plugin")
	}
	root, err := openSandbox(base)
	if err != nil {
		log.Fatal(err)
	}
	defer root.Close()
	driverkit.ServeWorkspace(&sandboxServer{root: root})
}

func openSandbox(base string) (*os.Root, error) {
	base, err := filepath.Abs(base)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(base, 0o700); err != nil {
		return nil, err
	}
	return os.OpenRoot(base)
}

func (*sandboxServer) GetWorkspacePluginManifest(context.Context, *pb.GetWorkspacePluginManifestRequest) (*pb.GetWorkspacePluginManifestResponse, error) {
	return &pb.GetWorkspacePluginManifestResponse{
		PluginName: "go-workspace-sandbox", PluginVersion: driverkit.Version, ApiVersion: "1",
		DriverNames: []string{driverName}, SupportsInspect: true, SupportsCleanup: true,
		OptionSchemas: []*pb.PluginOptionSchema{{
			Key: "sandbox_tier", Type: pb.PluginOptionType_PLUGIN_OPTION_TYPE_ENUM,
			DefaultValue: "standard", AllowedValues: []string{"standard", "strict"},
		}},
	}, nil
}

func (s *sandboxServer) PreparePluginWorkspace(_ context.Context, req *pb.PreparePluginWorkspaceRequest) (*pb.PreparePluginWorkspaceResponse, error) {
	name := uuid.NewString()
	if err := s.root.Mkdir(name, 0o700); err != nil {
		return nil, status.Errorf(codes.Internal, "create workspace: %v", err)
	}
	if label := req.GetSpec().GetPluginOptions()["label"]; label != "" {
		if err := s.root.WriteFile(filepath.Join(name, "label.txt"), []byte(label), 0o600); err != nil {
			return nil, status.Errorf(codes.Internal, "write workspace label: %v (rollback: %v)", err, s.root.RemoveAll(name))
		}
	}
	return &pb.PreparePluginWorkspaceResponse{Path: filepath.Join(s.root.Name(), name)}, nil
}

func (s *sandboxServer) workspaceName(path string) (string, error) {
	name := filepath.Base(path)
	id, err := uuid.Parse(name)
	if err != nil || id.String() != name || path != filepath.Join(s.root.Name(), name) {
		return "", status.Error(codes.InvalidArgument, "path must identify a direct child workspace of the sandbox root")
	}
	return name, nil
}

func (s *sandboxServer) InspectPluginWorkspace(_ context.Context, req *pb.InspectPluginWorkspaceRequest) (*pb.InspectPluginWorkspaceResponse, error) {
	name, err := s.workspaceName(req.GetPath())
	if err != nil {
		return nil, err
	}
	info, err := s.root.Lstat(name)
	if os.IsNotExist(err) || (err == nil && !info.IsDir()) {
		return nil, status.Error(codes.NotFound, "workspace directory does not exist")
	}
	if err != nil {
		return nil, status.Errorf(codes.Internal, "inspect workspace: %v", err)
	}
	return &pb.InspectPluginWorkspaceResponse{Summary: &pb.WorkspaceSummary{
		Mode: pb.WorkspaceMode_WORKSPACE_MODE_PLUGIN, Driver: driverName, WorkspaceRef: name,
	}}, nil
}

func (s *sandboxServer) CleanupPluginWorkspace(_ context.Context, req *pb.CleanupPluginWorkspaceRequest) (*pb.CleanupPluginWorkspaceResponse, error) {
	name, err := s.workspaceName(req.GetPath())
	if err != nil {
		return nil, err
	}
	if err := s.root.RemoveAll(name); err != nil {
		return nil, status.Errorf(codes.Internal, "remove workspace: %v", err)
	}
	return &pb.CleanupPluginWorkspaceResponse{Cleaned: true}, nil
}
