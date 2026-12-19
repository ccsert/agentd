package core

import (
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
	"testing"
)

func TestManagedWorkspacePolicy(t *testing.T) {
	valid := &pb.RunSpec{CollaborationMode: localOnly, ApprovalMode: "auto", RequireWorkspaceWrite: true, Workspace: &pb.WorkspaceSpec{Mode: pb.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE}}
	if err := validateManagedWorkspace(valid, originLocal); err != nil {
		t.Fatal(err)
	}
	if err := validateManagedWorkspace(valid, originRemote); err == nil {
		t.Fatal("remote workspace-write")
	}
	for _, alter := range []func(*pb.RunSpec){
		func(s *pb.RunSpec) { s.CollaborationMode = shared },
		func(s *pb.RunSpec) { s.Workspace.Mode = localDir },
		func(s *pb.RunSpec) { s.Workspace.ReuseExistingWorktree = true },
		func(s *pb.RunSpec) { s.Workspace.ResumeManagedWorktree = true },
		func(s *pb.RunSpec) { s.ApprovalMode = "auto_safe" },
		func(s *pb.RunSpec) { s.Workspace = nil },
	} {
		s := proto.CloneOf(valid)
		alter(s)
		if err := validateManagedWorkspace(s, originLocal); err == nil {
			t.Fatalf("accepted %v", s)
		}
	}
}
