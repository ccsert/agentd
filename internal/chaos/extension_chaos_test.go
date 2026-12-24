package chaos_test

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/hooks"
	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/testkit"
	"agentd.dev/agentd/internal/workspaces/gitworktree"
	v1 "agentd.dev/agentd/sdk/go/agentd/v1"
	goplugin "github.com/hashicorp/go-plugin"
)

type crashingHook struct {
	v1.UnimplementedHookPluginServiceServer
}

func (crashingHook) GetHookPluginManifest(context.Context, *v1.GetHookPluginManifestRequest) (*v1.GetHookPluginManifestResponse, error) {
	policy := v1.HookFailurePolicy_HOOK_FAILURE_POLICY_FAIL_CLOSED
	if os.Getenv("AGENTD_CHAOS9_POLICY") == "open" {
		policy = v1.HookFailurePolicy_HOOK_FAILURE_POLICY_FAIL_OPEN
	}
	return &v1.GetHookPluginManifestResponse{
		PluginName:           "crashing-hook",
		ApiVersion:           "1",
		HookPoints:           []v1.HookPoint{v1.HookPoint_HOOK_POINT_BEFORE_START_RUN},
		DefaultFailurePolicy: policy,
		DefaultTimeoutMs:     3000,
	}, nil
}

func (crashingHook) BeforeStartRun(_ context.Context, _ *v1.BeforeStartRunRequest) (*v1.BeforeStartRunResponse, error) {
	if err := os.WriteFile(os.Getenv("AGENTD_CHAOS9_MARKER"), []byte("entered BeforeStartRun"), 0600); err != nil {
		return nil, err
	}
	process, err := os.FindProcess(os.Getpid())
	if err != nil {
		return nil, err
	}
	if err := process.Kill(); err != nil {
		return nil, err
	}
	select {}
}

func TestMain(m *testing.M) {
	if os.Getenv(chaosFakeDockerEnv) != "" {
		os.Exit(runChaosFakeDockerCLI())
	}
	if peer := os.Getenv("AGENTD_TEST_HOST_PEER"); peer != "" {
		os.Exit(runHostPeer(peer))
	}
	handshake := hooks.HandshakeConfig
	if os.Getenv("AGENTD_CHAOS9_MARKER") != "" && os.Getenv(handshake.MagicCookieKey) == handshake.MagicCookieValue {
		goplugin.Serve(&goplugin.ServeConfig{
			HandshakeConfig: handshake,
			Plugins:         map[string]goplugin.Plugin{hooks.PluginKey: &hooks.GRPCPlugin{Impl: crashingHook{}}},
			GRPCServer:      goplugin.DefaultGRPCServer,
		})
		return
	}
	os.Exit(testkit.RunWithIsolatedKeyring(m))
}

func TestChaos9HookProcessKilledMidRPC(t *testing.T) {
	for _, policy := range []string{"closed", "open"} {
		t.Run(policy, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
			defer cancel()
			dir := t.TempDir()
			marker := filepath.Join(dir, "hook-entered")
			t.Setenv("AGENTD_CHAOS9_MARKER", marker)
			t.Setenv("AGENTD_CHAOS9_POLICY", policy)
			executable, err := os.Executable()
			if err != nil {
				t.Fatal(err)
			}
			plugin, err := hooks.LoadFromBinary(ctx, executable, "")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(plugin.Close)
			node := openChaosNode(t, filepath.Join(dir, "state.db"), "gate9", nil)
			node.kernel.WithLifecycleHooks(plugin.Hook)
			spec := &v1.RunSpec{RunId: "hook-crash", RuntimeId: node.driver.ID()}
			run, err := node.kernel.StartRun(ctx, spec, 0)
			if hit, readErr := os.ReadFile(marker); readErr != nil || string(hit) != "entered BeforeStartRun" {
				t.Fatalf("plugin did not enter BeforeStartRun: %q, %v", hit, readErr)
			}
			// A dead transport must answer before the hook's own timeout.
			_, rpcErr := plugin.RPC.GetHookPluginManifest(ctx, &v1.GetHookPluginManifestRequest{})
			if rpcErr == nil || ctx.Err() != nil {
				t.Fatalf("expected dead plugin transport, got %v (context %v)", rpcErr, ctx.Err())
			}
			if policy == "closed" {
				var rejection *core.PolicyError
				if !errors.As(err, &rejection) || rejection.Code != v1.FailureCode_FAILURE_CODE_HOOK_REJECTED {
					t.Fatalf("expected hook rejection, got %v", err)
				}
				if _, err := node.store.GetRun(ctx, spec.RunId); !errors.Is(err, spi.ErrRunNotFound) {
					t.Fatalf("rejected run left durable state: %v", err)
				}
				if got := node.kernel.ActiveRunCount(); got != 0 {
					t.Fatalf("rejected start left %d active runs", got)
				}
			} else {
				if err != nil {
					t.Fatal(err)
				}
				select {
				case session := <-node.driver.opened:
					session.succeed()
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				if err := node.kernel.Subscribe(ctx, run.GetStreamId(), 0, true, func(*v1.RecordEnvelope) error { return nil }); err != nil {
					t.Fatal(err)
				}
				record, err := node.store.GetRun(ctx, run.GetRunId())
				if err != nil || record.State != v1.RunState_RUN_STATE_SUCCEEDED || record.CompletedAt == nil {
					t.Fatalf("durable run = %+v, %v", record, err)
				}
				records, err := node.store.ListRecordsAfter(ctx, run.GetStreamId(), 0, 100)
				if err != nil {
					t.Fatal(err)
				}
				terminals := 0
				for _, record := range records {
					if record.GetControlEvent().GetKind() == v1.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL {
						terminals++
					}
				}
				if terminals != 1 {
					t.Fatalf("durable terminal record count = %d, want 1", terminals)
				}
			}
			if err := node.kernel.Shutdown(ctx); err != nil {
				t.Fatal(err)
			}
			if got := node.kernel.ActiveRunCount(); got != 0 {
				t.Fatalf("active runs = %d, want 0", got)
			}
		})
	}
}

type stalledWorkspace struct {
	entered chan struct{}
}

func (stalledWorkspace) Name() string { return "stalled-workspace" }

func (stalledWorkspace) Mode() v1.WorkspaceMode {
	return v1.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE
}

func (w stalledWorkspace) Prepare(ctx context.Context, _ string, _ *v1.WorkspaceSpec) (spi.PreparedWorkspace, error) {
	close(w.entered)
	<-ctx.Done()
	return spi.PreparedWorkspace{}, ctx.Err()
}

func TestChaos9ShutdownInterruptsWorkspacePrepare(t *testing.T) {
	node := openChaosNode(t, filepath.Join(t.TempDir(), "state.db"), "gate9", nil)
	provider := stalledWorkspace{entered: make(chan struct{})}
	runtimes := spi.NewRuntimeRegistry()
	runtimes.MustRegister(node.driver)
	workspaces := spi.NewWorkspaceRegistry(provider.Mode())
	workspaces.MustRegister(provider)
	kernel := core.NewKernel(runtimes, workspaces, node.store, nil)

	startCtx, cancelStart := context.WithCancel(t.Context())
	started := make(chan error, 1)
	done := make(chan struct{})
	t.Cleanup(func() {
		cancelStart()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Error("startup goroutine did not exit after cancellation")
		}
	})
	go func() {
		defer close(done)
		_, err := kernel.StartRun(startCtx, &v1.RunSpec{
			RunId: "prepare-crash", RuntimeId: node.driver.ID(),
			Workspace: &v1.WorkspaceSpec{PluginDriver: provider.Name()},
		}, 0)
		started <- err
	}()
	awaitChaosWithin(t, provider.entered, time.Second, "workspace prepare")
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := kernel.Shutdown(ctx); err != nil {
		t.Fatalf("shutdown did not cancel workspace prepare: %v", err)
	}
	if err := awaitChaosWithin(t, started, time.Second, "StartRun cancellation"); !errors.Is(err, context.Canceled) {
		t.Fatalf("StartRun returned %v, want context.Canceled", err)
	}
	if _, err := node.store.GetRun(ctx, "prepare-crash"); !errors.Is(err, spi.ErrRunNotFound) {
		t.Fatalf("interrupted startup left durable state: %v", err)
	}
}

func TestChaos9ShadowApplyRollsBackWhenGitIsKilled(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("fault injector requires a POSIX executable wrapper")
	}
	git, err := exec.LookPath("git")
	if err != nil {
		t.Fatal(err)
	}
	// These are independent caller operations. Keep the same deadline for
	// each one so setup and the injected failure cannot exhaust the retry.
	phase := func(name string) (context.Context, func()) {
		ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
		t.Cleanup(cancel)
		started := time.Now()
		return ctx, func() {
			t.Helper()
			t.Logf("%s took %s", name, time.Since(started))
			if err := ctx.Err(); err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			cancel()
		}
	}
	dir := t.TempDir()
	source := filepath.Join(dir, "source")
	if err := os.Mkdir(source, 0700); err != nil {
		t.Fatal(err)
	}
	write := func(path, text string, mode os.FileMode) {
		t.Helper()
		if err := os.WriteFile(path, []byte(text), mode); err != nil {
			t.Fatal(err)
		}
	}
	original := filepath.Join(source, "document")
	write(original, "original\n", 0644)
	provider := gitworktree.New(filepath.Join(dir, "cache"), filepath.Join(dir, "worktrees"))
	ctx, complete := phase("prepare")
	workspace, err := provider.Prepare(ctx, "gate9-shadow", &v1.WorkspaceSpec{
		LocalPath: source, AllowShadowGit: true, ShadowBaseId: "gate9",
	})
	if err != nil {
		t.Fatal(err)
	}
	complete()
	write(filepath.Join(workspace.Path, "document"), "edited\n", 0644)
	workdirs := []string{workspace.Path}
	ctx, complete = phase("preview")
	preview, err := provider.CheckMerge(ctx, workdirs, "", false)
	complete()
	if err != nil || !preview.GetClean() || preview.GetMergedTreeSha() == "" {
		t.Fatalf("preview: %v, %v", preview, err)
	}

	// Kill the Git child during post-install verification (while journal state is
	// still "applying"). The marker authenticates the fault point by capturing the
	// already-installed content before rollback restores the original file.
	marker := filepath.Join(dir, "before-commit")
	// Keep fault injection private to this directory. Git subprocesses do
	// not inherit application variables (including test-only variables).
	if err := os.Mkdir(filepath.Join(dir, "real"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(git, filepath.Join(dir, "real", "git")); err != nil {
		t.Fatal(err)
	}
	wrapper := `#!/bin/sh
root=${0%/*}
case " $* " in
  *" write-tree "*)
    if [ "$(cat "$root/source/document")" = edited ]; then
        cat "$root/source/document" > "$root/before-commit"
        kill -KILL "$$"
    fi
    ;;
esac
exec "$root/real/git" "$@"
`
	write(filepath.Join(dir, "git"), wrapper, 0700)
	originalPath := os.Getenv("PATH")
	t.Setenv("PATH", dir+string(os.PathListSeparator)+originalPath)
	ctx, complete = phase("interrupted apply and rollback")
	applied, err := provider.CheckMerge(ctx, workdirs, "", true)
	if err == nil || applied.GetApplied() || ctx.Err() != nil {
		t.Fatalf("interrupted apply: %v, %v (context %v)", applied, err, ctx.Err())
	}
	complete()
	if data, err := os.ReadFile(marker); err != nil || string(data) != "edited\n" {
		t.Fatalf("fault did not occur after installation: %q, %v", data, err)
	}
	if data, err := os.ReadFile(original); err != nil || string(data) != "original\n" {
		t.Fatalf("rollback did not restore the original: %q, %v", data, err)
	}
	entries, err := os.ReadDir(source)
	if err != nil || len(entries) != 1 || entries[0].Name() != "document" {
		t.Fatalf("rollback left staging artifacts: %v, %v", entries, err)
	}
	t.Setenv("PATH", originalPath)
	ctx, complete = phase("retry")
	retry, err := provider.CheckMerge(ctx, workdirs, "", true)
	complete()
	if err != nil || !retry.GetApplied() || retry.GetMergedTreeSha() != preview.GetMergedTreeSha() {
		t.Fatalf("retry did not apply the original preview: %v, %v", retry, err)
	}
	if data, err := os.ReadFile(original); err != nil || string(data) != "edited\n" {
		t.Fatalf("retry did not update the source: %q, %v", data, err)
	}
}
