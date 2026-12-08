package cli_test

import (
	"context"
	"strings"
	"testing"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
	"google.golang.org/protobuf/encoding/protojson"
)

type workspaceDaemon struct {
	hybridDaemon
	diff     func(*connect.Request[agentdv1.GetRunDiffRequest])
	merge    func(*agentdv1.CheckMergeWorkspacesRequest)
	siblings func(*agentdv1.ListSiblingRunsRequest)
}

func (d *workspaceDaemon) GetRunDiff(_ context.Context, req *connect.Request[agentdv1.GetRunDiffRequest]) (*connect.Response[agentdv1.GetRunDiffResponse], error) {
	d.diff(req)
	return connect.NewResponse(&agentdv1.GetRunDiffResponse{Branch: "feature", BaseSha: "base", HeadSha: "head", ShadowGit: true, Dirty: true,
		Files: []*agentdv1.ChangedFile{{Path: "a.txt", Status: "M", Additions: 1}}, Patch: "+added\n", PatchTruncated: true}), nil
}

func (d *workspaceDaemon) CheckMergeWorkspaces(_ context.Context, req *connect.Request[agentdv1.CheckMergeWorkspacesRequest]) (*connect.Response[agentdv1.CheckMergeWorkspacesResponse], error) {
	d.merge(req.Msg)
	return connect.NewResponse(&agentdv1.CheckMergeWorkspacesResponse{Conflicts: []*agentdv1.MergeConflictDetail{{Path: "a.txt", Reason: "content"}}}), nil
}

func (d *workspaceDaemon) ListSiblingRuns(_ context.Context, req *connect.Request[agentdv1.ListSiblingRunsRequest]) (*connect.Response[agentdv1.ListSiblingRunsResponse], error) {
	d.siblings(req.Msg)
	return connect.NewResponse(&agentdv1.ListSiblingRunsResponse{WorkspaceGroup: req.Msg.GetWorkspaceGroup(), Siblings: []*agentdv1.SiblingRunInfo{{RunId: "peer"}}}), nil
}

func TestWorkspaceCLI(t *testing.T) {
	t.Setenv("AGENTD_LOCAL_TOKEN", "")
	t.Setenv("AGENTD_RUN_TOKEN", "scoped")
	t.Setenv("AGENTD_RUN_ID", "self")
	t.Setenv("AGENTD_WORKSPACE_GROUP", "team")
	t.Run("diff and connection precedence", func(t *testing.T) {
		for _, tc := range []struct{ name, local, flag, want string }{
			{"scoped", "", "", "scoped"}, {"local", "local", "", "local"}, {"explicit", "local", "explicit", "explicit"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				t.Setenv("AGENTD_LOCAL_TOKEN", tc.local)
				addr := serveCLI(t, &workspaceDaemon{diff: func(req *connect.Request[agentdv1.GetRunDiffRequest]) {
					if req.Header().Get("Authorization") != "Bearer "+tc.want || req.Msg.GetRunId() != "peer" || !req.Msg.GetIncludePatch() || req.Msg.GetMaxPatchBytes() != 123 {
						t.Error("unexpected diff request or authorization")
					}
				}})
				t.Setenv("AGENTD_ENDPOINT", addr)
				args := []string{"diff", "peer", "--patch", "--max-patch-bytes", "123"}
				if tc.flag != "" {
					t.Setenv("AGENTD_ENDPOINT", "invalid://ignored")
					args = append(args, "--addr", addr, "--token", tc.flag)
				}
				out, _, err := execCLI(t, "", nil, args...)
				if err != nil {
					t.Fatal(err)
				}
				mustContain(t, out, "feature", "a.txt", "+added", "[patch truncated]")
				out, _, err = execCLI(t, "", nil, append(args, "--json")...)
				var diff agentdv1.GetRunDiffResponse
				if err != nil || protojson.Unmarshal([]byte(out), &diff) != nil || !diff.GetShadowGit() {
					t.Fatalf("diff JSON = %q, error = %v", out, err)
				}
			})
		}
	})
	t.Run("merge conflict report", func(t *testing.T) {
		for _, apply := range []bool{false, true} {
			addr := serveCLI(t, &workspaceDaemon{merge: func(req *agentdv1.CheckMergeWorkspacesRequest) {
				if strings.Join(req.GetRunIds(), ",") != "one,two" || req.GetTargetBaseRef() != "main" || req.GetApplyToLocalPath() != apply {
					t.Errorf("merge request = %v", req)
				}
			}})
			args := []string{"merge-check", "one", "two", "--base", "main"}
			if apply {
				args = append(args, "--apply", "--json")
			}
			out, _, err := execCLI(t, addr, nil, args...)
			if (err != nil) != apply {
				t.Fatalf("apply=%t, error=%v", apply, err)
			}
			mustContain(t, out, "a.txt", "content")
			if apply {
				var report agentdv1.CheckMergeWorkspacesResponse
				if protojson.Unmarshal([]byte(out), &report) != nil || len(report.GetConflicts()) != 1 {
					t.Fatalf("merge JSON = %q", out)
				}
			}
		}
	})
	t.Run("siblings and grouped runs", func(t *testing.T) {
		for _, explicit := range []bool{false, true} {
			runID, group, limit := "self", "team", int32(20)
			args := []string{"siblings"}
			if explicit {
				runID, group, limit = "another", "other", 3
				args = append(args, "--run-id", runID, "--group", group, "--limit", "3", "--json")
			}
			daemon := &workspaceDaemon{siblings: func(req *agentdv1.ListSiblingRunsRequest) {
				if req.GetRunId() != runID || req.GetWorkspaceGroup() != group || req.GetLimit() != limit {
					t.Errorf("siblings request = %v", req)
				}
			}}
			daemon.list = func(req *agentdv1.ListRunsRequest) *agentdv1.ListRunsResponse {
				if req.GetWorkspaceGroup() != group {
					t.Errorf("runs request = %v", req)
				}
				return &agentdv1.ListRunsResponse{}
			}
			addr := serveCLI(t, daemon)
			out, _, err := execCLI(t, addr, nil, args...)
			if err != nil {
				t.Fatal(err)
			}
			mustContain(t, out, "peer")
			if _, _, err = execCLI(t, addr, nil, "runs", "--group", group); err != nil {
				t.Fatal(err)
			}
		}
	})
}

func TestLocalWorktreeFlags(t *testing.T) {
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"--local-worktree"}, "requires --workdir"},
		{[]string{"--shadow-git"}, "requires --local-worktree"},
		{[]string{"--shadow-base-id", "base"}, "requires --shadow-git"},
		{[]string{"--visibility", "unknown"}, "invalid --visibility"},
		{[]string{"--local-worktree", "--repo-url", "remote"}, "mutually exclusive"},
		{[]string{"--local-worktree", "--docker-image", "image"}, "mutually exclusive"},
		{[]string{"--local-worktree", "--workspace-plugin", "plugin"}, "mutually exclusive"},
	} {
		t.Run(strings.Join(tc.args, " "), func(t *testing.T) {
			_, _, err := execCLI(t, "", nil, append([]string{"run", "--runtime", "runtime", "prompt"}, tc.args...)...)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("want %q, got %v", tc.want, err)
			}
		})
	}
	dir := t.TempDir()
	addr := serveCLI(t, &mockDaemon{start: func(spec *agentdv1.RunSpec) {
		ws := spec.GetWorkspace()
		if ws.GetMode() != agentdv1.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE || ws.GetLocalPath() != dir || !ws.GetAllowShadowGit() || ws.GetShadowBaseId() != "base" ||
			spec.GetWorkspaceGroup() != "team" || spec.GetAgentVisibility() != agentdv1.AgentVisibility_AGENT_VISIBILITY_SIBLINGS_COLLABORATE {
			t.Errorf("run spec = %v", spec)
		}
	}})
	_, _, err := execCLI(t, addr, nil, "run", "--runtime", "runtime", "--watch=false", "--workdir", dir, "--local-worktree", "--shadow-git",
		"--shadow-base-id", "base", "--workspace-group", "team", "--visibility", "siblings_collaborate", "prompt")
	if err != nil {
		t.Fatal(err)
	}
}
