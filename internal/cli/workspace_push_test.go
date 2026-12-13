package cli_test

import (
	"context"
	"strings"
	"testing"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
)

type pushDaemon struct{ mockDaemon }

func (*pushDaemon) PushRunWorkspace(_ context.Context, req *connect.Request[pb.PushRunWorkspaceRequest]) (*connect.Response[pb.PushRunWorkspaceResponse], error) {
	return connect.NewResponse(&pb.PushRunWorkspaceResponse{TargetRef: req.Msg.TargetRef, HeadSha: req.Msg.ExpectedHeadSha, RemoteSha: strings.Repeat("2", 40)}), nil
}

func TestRepoCredentialCLI(t *testing.T) {
	started := make(chan *pb.RunSpec, 1)
	addr := serveCLI(t, &pushDaemon{mockDaemon{start: func(spec *pb.RunSpec) { started <- spec }}})
	args := []string{"run", "--runtime", "example", "--watch=false", "--repo-credentials-ref", "vault:read"}
	if _, _, err := execCLI(t, addr, nil, args...); err == nil {
		t.Fatal("accepted a repository grant without a remote")
	}
	if _, _, err := execCLI(t, addr, nil, append(args, "--repo-url", "https://example.invalid/org/repo", "hello")...); err != nil {
		t.Fatal(err)
	}
	select {
	case spec := <-started:
		if spec.GetWorkspace().GetRepoCredentialsRef() != "vault:read" || len(spec.GetRunCredentials()) != 0 {
			t.Fatal("unexpected repository reference")
		}
	default:
		t.Fatal("no request received")
	}
	push := []string{"workspace-push", "one", "--expected-head-sha", strings.Repeat("a", 40), "--target-ref", "refs/heads/feature/one", "--repo-credentials-ref", "vault:publish"}
	for _, args := range [][]string{push[:4], push, append(push, "--json")} {
		out, _, err := execCLI(t, addr, nil, args...)
		if err == nil || out != "" {
			t.Fatal("printed a success receipt for an incomplete or mismatched result")
		}
	}
}
