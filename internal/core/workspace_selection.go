package core

import pb "agentd.dev/agentd/sdk/go/agentd/v1"

func (k *Kernel) selectRemoteWorkspace(spec *pb.RunSpec, origin pb.RunOrigin) {
	if origin != originRemote || k.workspaces == nil {
		return
	}
	ws := spec.GetWorkspace()
	switch ws.GetMode() {
	case pb.WorkspaceMode_WORKSPACE_MODE_UNSPECIFIED, pb.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE, pb.WorkspaceMode_WORKSPACE_MODE_LOCAL_DIR:
	default:
		return
	}
	if ws.GetRepoUrl() != "" || ws.GetLocalPath() != "" || ws.GetWorktreePath() != "" ||
		ws.GetPluginDriver() != "" || ws.GetContainerImage() != "" || hasWorkspaceRestore(ws) {
		return
	}
	if _, err := k.workspaces.Resolve(&pb.WorkspaceSpec{Mode: pb.WorkspaceMode_WORKSPACE_MODE_EPHEMERAL}); err != nil {
		return
	}
	if ws == nil {
		ws = &pb.WorkspaceSpec{}
		spec.Workspace = ws
	}
	// Falling back to an isolated run directory never opts into sharing
	// files between turns, even if a different mode requested reuse.
	ws.ReuseExistingWorktree = false
	ws.Mode = pb.WorkspaceMode_WORKSPACE_MODE_EPHEMERAL
}
