package transport_test

import (
	"errors"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/transport"
	"agentd.dev/agentd/internal/workspaces/localdir"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
)

func localRequest[T any](msg *T) *connect.Request[T] {
	req := connect.NewRequest(msg)
	req.Header().Set("Authorization", "Bearer local-token")
	return req
}

func TestWorkspaceGrantsDuringRun(t *testing.T) {
	ctx := t.Context()
	_, kernel, store, driver := tunnelFixture(t, "", localdir.New(nil))
	cfg := config.Config{Profile: "desktop", TrustTier: "personal", LocalAuth: true, ListenAddr: "auto"}
	srv := transport.NewDaemonServer(cfg, "machine", kernel).WithLocalAuthToken("local-token")
	if err := srv.EnableWorkspaceGrants(ctx, store); err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()
	c := agentdv1connect.NewDaemonServiceClient(ts.Client(), ts.URL)
	a, b := t.TempDir(), t.TempDir()
	start := func(id, path string) error {
		_, err := c.StartRun(ctx, localRequest(&pb.StartRunRequest{
			IdempotencyKey: id,
			Spec: &pb.RunSpec{
				RunId: id, RuntimeId: driver.ID(),
				Workspace: &pb.WorkspaceSpec{Mode: pb.WorkspaceMode_WORKSPACE_MODE_LOCAL_DIR, LocalPath: path},
			},
		}))
		return err
	}
	denied := func(id, path string) {
		t.Helper()
		err := start(id, path)
		var ce *connect.Error
		if !errors.As(err, &ce) || ce.Code() != connect.CodeFailedPrecondition || len(ce.Details()) != 1 {
			t.Fatalf("denial: %v", err)
		}
		detail, err := ce.Details()[0].Value()
		failure, ok := detail.(*pb.FailureDetail)
		if err != nil || !ok || failure.Code != pb.FailureCode_FAILURE_CODE_WORKSPACE_ACCESS_DENIED {
			t.Fatalf("detail %v %v", detail, err)
		}
	}
	if _, err := c.GrantWorkspaceAccess(ctx, connect.NewRequest(&pb.GrantWorkspaceAccessRequest{Path: a})); connect.CodeOf(err) != connect.CodeUnauthenticated {
		t.Fatal(err)
	}
	for _, path := range []string{".", filepath.VolumeName(a) + string(filepath.Separator)} {
		if _, err := c.GrantWorkspaceAccess(ctx, localRequest(&pb.GrantWorkspaceAccessRequest{Path: path})); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Fatalf("accepted %q: %v", path, err)
		}
	}
	if _, err := c.StartRun(ctx, localRequest(&pb.StartRunRequest{Spec: &pb.RunSpec{RuntimeId: " "}})); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("empty runtime: %v", err)
	}
	denied("first", a)
	grant := func(path string) string {
		res, err := c.GrantWorkspaceAccess(ctx, localRequest(&pb.GrantWorkspaceAccessRequest{Path: path}))
		if err != nil {
			t.Fatal(err)
		}
		return res.Msg.GetGrant().GetRoot()
	}
	root := grant(a)
	if err := start("first", a); err != nil {
		t.Fatal(err)
	}
	first := receive(t, driver.sessions)
	if err := os.Symlink(b, filepath.Join(a, "link")); err == nil {
		denied("escape", filepath.Join(a, "link"))
	}
	denied("second", b)
	grant(b)
	if err := start("second", b); err != nil {
		t.Fatal(err)
	}
	second := receive(t, driver.sessions)
	if _, err := c.RevokeWorkspaceAccess(ctx, localRequest(&pb.RevokeWorkspaceAccessRequest{Root: root})); err != nil {
		t.Fatal(err)
	}
	access, err := c.CheckWorkspaceAccess(ctx, localRequest(&pb.CheckWorkspaceAccessRequest{Path: a}))
	if err != nil || access.Msg.Allowed || kernel.ActiveRunCount() != 2 {
		t.Fatalf("revoke %v %v runs=%d", access, err, kernel.ActiveRunCount())
	}
	first.emitText("still alive")
	first.succeed()
	second.succeed()
	for _, wantCached := range []bool{false, true} {
		stream, err := c.StreamRuntimeProbes(ctx, localRequest(&pb.StreamRuntimeProbesRequest{MaxAgeSeconds: 15, RuntimeIds: []string{driver.ID()}}))
		if err != nil {
			t.Fatal(err)
		}
		if !stream.Receive() || stream.Msg().Cached != wantCached || stream.Msg().Runtime.RuntimeId != driver.ID() || stream.Receive() || stream.Err() != nil {
			t.Fatalf("stream %v", stream.Err())
		}
		stream.Close()
	}
}

func TestWorkspaceGrantBoundaries(t *testing.T) {
	ctx := t.Context()
	configured := t.TempDir()
	_, kernel, store, _ := tunnelFixture(t, "", localdir.New([]string{configured}))
	cfg := config.Config{Profile: "private", TrustTier: "personal", LocalAuth: true, ListenAddr: "auto", AllowedWorkspaceRoot: []string{configured}}
	for _, mutate := range []func(*config.Config){
		func(c *config.Config) { c.TrustTier = "shared_isolated" },
		func(c *config.Config) { c.LocalAuth = false },
		func(c *config.Config) { c.ListenAddr = "127.0.0.1:12345" },
	} {
		bad := cfg
		mutate(&bad)
		if bad.ValidateWorkspaceGrants(true) == nil {
			t.Fatal("invalid grant mode")
		}
	}
	if cfg.ValidateWorkspaceGrants(false) == nil {
		t.Fatal("grants allowed with remote tunnel")
	}
	srv := transport.NewDaemonServer(cfg, "machine", kernel)
	if err := srv.EnableWorkspaceGrants(ctx, store); err == nil {
		t.Fatal("missing bearer")
	}
	srv.WithLocalAuthToken("local-token")
	if _, err := srv.GrantWorkspaceAccess(ctx, localRequest(&pb.GrantWorkspaceAccessRequest{Path: configured})); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatal("grants unexpectedly enabled")
	}
	if err := srv.EnableWorkspaceGrants(ctx, store); err != nil {
		t.Fatal(err)
	}
	granted, err := srv.GrantWorkspaceAccess(ctx, localRequest(&pb.GrantWorkspaceAccessRequest{Path: configured, Persistent: true}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := srv.RevokeWorkspaceAccess(ctx, localRequest(&pb.RevokeWorkspaceAccessRequest{Root: granted.Msg.Grant.Root})); err != nil {
		t.Fatal(err)
	}
	checked, err := srv.CheckWorkspaceAccess(ctx, localRequest(&pb.CheckWorkspaceAccessRequest{Path: configured}))
	if err != nil || !checked.Msg.Configured || !checked.Msg.Allowed {
		t.Fatalf("static grant lost %v %v", checked, err)
	}
}
