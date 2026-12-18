package local_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"agentd.dev/agentd/internal/cli"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/local"
	"connectrpc.com/connect"
)

func TestMain(m *testing.M) {
	if len(os.Args) > 1 && os.Args[1] == "--local-sdk-fixture" {
		runFixture()
		return
	}
	if len(os.Args) > 2 && os.Args[1] == "daemon" && os.Args[2] == "run" {
		if os.Getenv("TEST_LOCAL_HOST_FAIL") == "1" {
			fmt.Fprintln(os.Stderr, "fixture startup failure")
			os.Exit(2)
		}
		if err := cli.NewRootCmd().Execute(); err != nil {
			os.Exit(1)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func isolatedOptions(t *testing.T) local.Options {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("requires Unix socket and process signals")
	}
	home, err := os.MkdirTemp("/tmp", "ah-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(home) })
	for _, kv := range os.Environ() {
		key, _, _ := strings.Cut(kv, "=")
		if strings.HasPrefix(key, "AGENTD_") {
			t.Setenv(key, "")
			os.Unsetenv(key)
		}
	}
	t.Setenv("HOME", home)
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	if path := os.Getenv("TEST_LOCAL_HOST_BINARY"); path != "" {
		exe = path
	}
	return local.Options{Profile: "desktop", Executable: exe}
}

func TestLocalHostLifecycle(t *testing.T) {
	opts := isolatedOptions(t)
	ctx, cancel := context.WithTimeout(t.Context(), 35*time.Second)
	defer cancel()
	var hosts [2]*local.Host
	var errs [2]error
	var wg sync.WaitGroup
	for i := range hosts {
		wg.Go(func() { hosts[i], errs[i] = local.EnsureLocal(ctx, opts) })
	}
	wg.Wait()
	for _, h := range hosts {
		if h != nil {
			defer h.Close(ctx)
		}
	}
	if errs[0] != nil || errs[1] != nil {
		t.Fatalf("launch %v", errs)
	}
	owner, borrowed := hosts[0], hosts[1]
	if !owner.Owned() {
		owner, borrowed = borrowed, owner
	}
	if !owner.Owned() || borrowed.Owned() || owner.Status.GetProcessId() != borrowed.Status.GetProcessId() {
		t.Fatal("wrong ownership")
	}
	t.Logf("concurrent startup %d", owner.Status.GetProcessId())
	if err := borrowed.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := owner.Grant(ctx, t.TempDir(), false); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	grant, err := owner.Grant(ctx, dir, true)
	if err != nil {
		t.Fatal(err)
	}
	if grant2, err := owner.Grant(ctx, dir, false); err != nil || !grant2.GetPersistent() {
		t.Fatalf("downgrade: %v %v", grant2, err)
	}
	if err := owner.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(dir); err != nil {
		t.Fatal(err)
	}
	next, err := local.EnsureLocal(ctx, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer next.Close(ctx)
	if !next.Owned() || next.Status.ProcessId == owner.Status.ProcessId {
		t.Fatal("did not restart")
	}
	rows, err := next.Client.ListWorkspaceGrants(ctx, connect.NewRequest(&pb.ListWorkspaceGrantsRequest{}))
	if err != nil || len(rows.Msg.Grants) != 1 || rows.Msg.Grants[0].Root != grant.Root {
		t.Fatalf("restart grants %v %v", rows, err)
	}
	revoked, err := next.Client.RevokeWorkspaceAccess(ctx, connect.NewRequest(&pb.RevokeWorkspaceAccessRequest{Root: grant.Root}))
	if err != nil || !revoked.Msg.Removed {
		t.Fatalf("offline revoke: %v %v", revoked, err)
	}
	if _, err := os.Stat(filepath.Join(os.Getenv("HOME"), ".agentd", "profiles", opts.Profile, "config.yaml")); !os.IsNotExist(err) {
		t.Fatal("unexpected config file")
	}
	t.Logf("restart %d, persistent grant survived and revoked offline", next.Status.ProcessId)
}

func TestLocalHostStartupError(t *testing.T) {
	opts := isolatedOptions(t)
	opts.Executable, _ = os.Executable()
	t.Setenv("TEST_LOCAL_HOST_FAIL", "1")
	_, err := local.EnsureLocal(t.Context(), opts)
	if err == nil || !strings.Contains(err.Error(), "fixture startup failure") {
		t.Fatalf("stderr: %v", err)
	}
	opts.Profile = "default"
	if _, err := local.EnsureLocal(t.Context(), opts); err == nil || !strings.Contains(err.Error(), "dedicated") {
		t.Fatalf("default profile: %v", err)
	}
}
