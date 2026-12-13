package chaos_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/cgi"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"agentd.dev/agentd/internal/cli"
	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/transport"
	"agentd.dev/agentd/internal/workspaces/gitworktree"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	rpc "agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

const (
	branchForPush    = "refs/heads/teams/one"
	repoReadFixture  = "synthetic-read-grant"
	repoWriteFixture = "synthetic-write-grant"
)

type pushResolver struct{ remote string }

// Deliberately return material without checking it. The provider must enforce
// its own boundary even when an external resolver omits the check.
func (r pushResolver) ResolveRepoCredentials(_ context.Context, ref string, req spi.RepoCredentialRequest) (spi.RepoCredentials, error) {
	c := spi.RepoCredentials{RemoteURL: r.remote, Purposes: []spi.RepoCredentialPurpose{spi.RepoWrite},
		WriteRefs: []string{branchForPush}, ExpiresAt: time.Now().Add(time.Minute), Password: repoWriteFixture}
	switch ref {
	case "vault:publish":
	case "vault:another":
		c.RemoteURL += "-other"
	case "vault:expired":
		c.ExpiresAt = time.Now().Add(-time.Minute)
	case "vault:read":
		c.Purposes = []spi.RepoCredentialPurpose{spi.RepoRead}
		c.WriteRefs = nil
	default:
		return spi.RepoCredentials{}, errors.New("fixture resolver " + repoWriteFixture)
	}
	return c, nil
}

func fixtureGitCommand(ctx context.Context, dir string, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, "git", append([]string{"-C", dir, "-c", "user.name=Fixture", "-c", "user.email=test@example.test", "-c", "core.hooksPath=" + os.DevNull}, args...)...)
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=" + os.DevNull}
	return cmd
}

func TestControlledWorkspacePush(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	root := t.TempDir()
	source := filepath.Join(root, "source")
	if err := os.Mkdir(source, 0700); err != nil {
		t.Fatal(err)
	}
	git := func(dir string, args ...string) string {
		t.Helper()
		out, err := fixtureGitCommand(ctx, dir, args...).CombinedOutput()
		if err != nil {
			t.Fatalf("fixture git %s: %v, %s", args[0], err, out)
		}
		return strings.TrimSpace(string(out))
	}
	git(source, "init", "-b", "main")
	git(source, "commit", "--allow-empty", "-m", "initial")
	git(source, "config", "http.receivepack", "true")
	original := git(source, "rev-parse", "HEAD")
	// A second, stale mirror serves a different, well-formed SHA for the
	// same branch. A successful ls-remote alone must not confirm the push.
	git(root, "clone", "--bare", "--no-local", source, "stale")
	git(filepath.Join(root, "stale"), "update-ref", branchForPush, original)
	path, err := exec.LookPath("git")
	if err != nil {
		t.Fatal(err)
	}
	backend := &cgi.Handler{Path: path, Args: []string{"http-backend"}, Dir: root,
		Env: []string{"GIT_PROJECT_ROOT=" + root, "GIT_HTTP_EXPORT_ALL=1", "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=" + os.DevNull}}
	var network, writes, reads atomic.Int32
	var failReadback, staleReadback atomic.Bool
	repo := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		network.Add(1)
		_, password, ok := r.BasicAuth()
		if !ok || password != repoWriteFixture && password != repoReadFixture || !strings.HasPrefix(r.URL.Path, "/source/") {
			http.Error(w, "missing test identity", http.StatusUnauthorized)
			return
		}
		if r.URL.Query().Get("service") == "git-receive-pack" || strings.HasSuffix(r.URL.Path, "/git-receive-pack") {
			if password != repoWriteFixture {
				http.Error(w, "read only", http.StatusForbidden)
				return
			}
			if r.Method == "POST" {
				writes.Add(1)
			}
		} else if password == repoWriteFixture {
			reads.Add(1)
			if failReadback.Load() {
				http.Error(w, repoWriteFixture, http.StatusServiceUnavailable)
				return
			}
			if staleReadback.Load() {
				r.URL.Path = strings.Replace(r.URL.Path, "/source/", "/stale/", 1)
			}
		}
		backend.ServeHTTP(w, r)
	}))
	defer repo.Close()
	remote := repo.URL + "/source"
	provider := gitworktree.New(filepath.Join(root, "cache"), filepath.Join(root, "trees")).
		WithScratchDir(filepath.Join(root, "tmp")).WithRepoCredentialResolver(pushResolver{remote})
	type session struct {
		dir    string
		events chan *pb.RecordEnvelope
	}
	started := make(chan session, 1)
	driver := isolationDriver{id: "publish-fixture", open: func(_ context.Context, r spi.OpenRequest) (spi.RuntimeSession, error) {
		if r.Spec.GetWorkspace().GetRepoCredentialsRef() != "" || r.Spec.GetRunCredentials()["repo_auth"] != "" ||
			r.Spec.GetRunCredentials()["other"] != "unrelated-value" {
			return nil, errors.New("unexpected runtime credentials")
		}
		events := make(chan *pb.RecordEnvelope, 1)
		started <- session{r.ResolvedWorkdir, events}
		return isolationSession{events: events}, nil
	}}
	k, store := newIsolationKernel(t, ctx, driver)
	k.Workspaces().MustRegister(provider)
	const operator = "local-push-fixture"
	api := httptest.NewServer(transport.NewDaemonServer(config.Config{}, "node", k).WithLocalAuthToken(operator).Handler())
	defer api.Close()
	client := rpc.NewDaemonServiceClient(api.Client(), api.URL)
	read, err := json.Marshal(spi.RepoCredentials{RemoteURL: remote, Purposes: []spi.RepoCredentialPurpose{spi.RepoRead}, ExpiresAt: time.Now().Add(time.Minute), Password: repoReadFixture})
	if err != nil {
		t.Fatal(err)
	}
	spec := &pb.RunSpec{RuntimeId: driver.ID(), RunId: "publish-run", SessionId: "publish-session", CloseAfterTurn: true,
		RunCredentials: map[string]string{"repo_auth": string(read), "other": "unrelated-value"},
		Workspace:      &pb.WorkspaceSpec{Mode: provider.Mode(), RepoUrl: remote, RepoCredentialsRef: "run_cred:repo_auth"}}
	run, err := client.StartRun(ctx, chaosAuth(&pb.StartRunRequest{Spec: spec}, operator))
	if err != nil {
		t.Fatal(err)
	}
	work := <-started
	git(work.dir, "commit", "--allow-empty", "-m", "reviewed")
	commit := git(work.dir, "rev-parse", "HEAD")
	request := &pb.PushRunWorkspaceRequest{RunId: spec.RunId, ExpectedHeadSha: commit, TargetRef: branchForPush, RepoCredentialsRef: "vault:publish"}
	reject := func(t *testing.T, q *pb.PushRunWorkspaceRequest, code connect.Code) {
		t.Helper()
		before := network.Load()
		_, err := client.PushRunWorkspace(ctx, chaosAuth(q, operator))
		if err == nil || connect.CodeOf(err) != code || strings.Contains(err.Error(), repoWriteFixture) || before != network.Load() {
			t.Fatalf("want local rejection %s, got %v, new requests %d", code, err, network.Load()-before)
		}
	}
	reject(t, request, connect.CodeFailedPrecondition)
	work.events <- &pb.RecordEnvelope{Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
		Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, RunState: pb.RunState_RUN_STATE_SUCCEEDED,
	}}}
	if err := k.Subscribe(ctx, run.Msg.GetStreamId(), 0, true, func(r *pb.RecordEnvelope) error {
		if strings.Contains(r.String(), repoReadFixture) {
			return errors.New("repository credential in WAL")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, ref, target, sha string
		code                   connect.Code
	}{
		{"read-only", "vault:read", branchForPush, commit, connect.CodePermissionDenied},
		{"other-repo", "vault:another", branchForPush, commit, connect.CodePermissionDenied},
		{"expired", "vault:expired", branchForPush, commit, connect.CodePermissionDenied},
		{"missing", "vault:absent", branchForPush, commit, connect.CodePermissionDenied},
		{"run-only", "run_cred:repo_auth", branchForPush, commit, connect.CodePermissionDenied},
		{"branch", "vault:publish", "refs/heads/main", commit, connect.CodePermissionDenied},
		{"tag", "vault:publish", "refs/tags/v1", commit, connect.CodeInvalidArgument},
		{"wrong-head", "vault:publish", branchForPush, original, connect.CodeFailedPrecondition},
		{"symbolic", "vault:publish", branchForPush, "HEAD", connect.CodeInvalidArgument},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := proto.CloneOf(request)
			q.RepoCredentialsRef, q.TargetRef, q.ExpectedHeadSha = tc.ref, tc.target, tc.sha
			reject(t, q, tc.code)
		})
	}
	git(work.dir, "config", "remote.origin.url", remote+"-other")
	reject(t, request, connect.CodeFailedPrecondition)
	git(work.dir, "config", "remote.origin.url", remote)
	git(work.dir, "commit", "--allow-empty", "-m", "newer")
	reject(t, request, connect.CodeFailedPrecondition)
	git(work.dir, "checkout", "--detach", commit)

	t.Setenv("AGENTD_LOCAL_TOKEN", operator)
	var stdout, stderr bytes.Buffer
	cmd := cli.NewRootCmd()
	cmd.SetArgs([]string{"--addr", api.URL, "--json", "workspace-push", request.RunId, "--target-ref", branchForPush, "--expected-head-sha", commit, "--repo-credentials-ref", "vault:publish"})
	cmd.SetOut(&stdout)
	cmd.SetErr(&stderr)
	if err := cmd.ExecuteContext(ctx); err != nil {
		t.Fatalf("workspace push: %v", err)
	}
	var receipt pb.PushRunWorkspaceResponse
	if err := protojson.Unmarshal(stdout.Bytes(), &receipt); err != nil || receipt.RemoteSha != commit || receipt.HeadSha != commit || receipt.TargetRef != branchForPush ||
		writes.Load() != 1 || reads.Load() < 1 || strings.Contains(stderr.String()+stdout.String(), repoWriteFixture) {
		t.Fatalf("missing verified receipt, writes=%d, reads=%d, decode=%v", writes.Load(), reads.Load(), err)
	}
	if git(source, "rev-parse", branchForPush) != commit || git(source, "rev-parse", "main") != original {
		t.Fatal("unexpected remote branch state")
	}
	t.Run("readback-required", func(t *testing.T) {
		failReadback.Store(true)
		defer failReadback.Store(false)
		before := reads.Load()
		_, err := client.PushRunWorkspace(ctx, chaosAuth(request, operator))
		if connect.CodeOf(err) != connect.CodeUnknown || reads.Load() <= before || strings.Contains(err.Error(), repoWriteFixture) {
			t.Fatal("unconfirmed push was not reported as unknown")
		}
	})
	t.Run("readback-sha-mismatch", func(t *testing.T) {
		staleReadback.Store(true)
		defer staleReadback.Store(false)
		before := reads.Load()
		_, err := client.PushRunWorkspace(ctx, chaosAuth(request, operator))
		if connect.CodeOf(err) != connect.CodeUnknown || reads.Load() <= before {
			t.Fatal("a stale remote SHA must not confirm a push")
		}
	})
	t.Run("non-fast-forward", func(t *testing.T) {
		git(source, "checkout", "-b", "side", original)
		git(source, "commit", "--allow-empty", "-m", "diverged")
		diverged := git(source, "rev-parse", "HEAD")
		git(source, "update-ref", branchForPush, diverged)
		if _, err := client.PushRunWorkspace(ctx, chaosAuth(request, operator)); err == nil || git(source, "rev-parse", branchForPush) != diverged {
			t.Fatal("non-fast-forward update was allowed")
		}
	})
	row, err := store.GetRun(ctx, request.RunId)
	if err != nil || row.State != pb.RunState_RUN_STATE_SUCCEEDED {
		t.Fatal("push changed the Run state")
	}
}

func TestPushNeedsAuthenticatedOperator(t *testing.T) {
	k, _ := newIsolationKernel(t, t.Context(), isolationDriver{id: "no-run"})
	s := httptest.NewServer(transport.NewDaemonServer(config.Config{}, "node", k).Handler())
	defer s.Close()
	c := rpc.NewDaemonServiceClient(s.Client(), s.URL)
	if _, err := c.PushRunWorkspace(t.Context(), connect.NewRequest(&pb.PushRunWorkspaceRequest{})); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Errorf("daemon without local auth: %v", err)
	}
}
