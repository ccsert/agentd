// SPDX-License-Identifier: Apache-2.0

package chaos_test

import (
	"bytes"
	"context"
	"errors"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"agentd.dev/agentd/internal/app"
	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/pluginmgr"
	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/transport"
	"agentd.dev/agentd/internal/vault"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
	"google.golang.org/protobuf/encoding/protojson"
)

const (
	controlsVaultAlias  = "magpie_key"
	controlsVaultKey    = "sk-chaos-gate-12-only-used-as-test-data"
	controlsVaultMarker = "{{agentd:secret:" + controlsVaultAlias + "}}"
)

type controlsDriver struct {
	chaosDriver
	requests chan spi.OpenRequest
}

func (d *controlsDriver) OpenSession(ctx context.Context, req spi.OpenRequest) (spi.RuntimeSession, error) {
	select {
	case d.requests <- req:
		return d.chaosDriver.OpenSession(ctx, req)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestChaos12OrchestratorControls(t *testing.T) {
	// Both sides of this test use the same isolated fixture key.
	t.Setenv("AGENTD_MASTER_KEY", strings.Repeat("12", 32))
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is unavailable")
	}
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	cfg := config.Config{
		Profile: "chaos12", DataDir: filepath.Join(root, "daemon"),
		PluginsDir: filepath.Join(root, "plugins"), RuntimesDir: filepath.Join(root, "runtimes"),
		HooksDir: filepath.Join(root, "hooks"), AllowedWorkspaceRoot: []string{root},
		LocalAuth: true, PluginAllowlist: make(map[string]string),
	}
	vaultCfg := config.Config{Profile: cfg.Profile, DataDir: filepath.Join(root, "vault-profile")}
	if err := os.MkdirAll(cfg.PluginsDir, 0o700); err != nil {
		t.Fatal(err)
	}
	hookName := "agentd-hook-secret-vault"
	if runtime.GOOS == "windows" {
		hookName += ".exe"
	}
	cfg.PluginAllowlist[hookName] = buildVaultChaosPlugin(t, cfg.PluginsDir, hookName, "../../cmd/agentd-hook-secret-vault")
	for key, value := range map[string]string{"profile": vaultCfg.Profile, "data_dir": vaultCfg.DataDir} {
		if err := pluginmgr.SetOption(cfg, hookName, key, value); err != nil {
			t.Fatal(err)
		}
	}

	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	driver := &controlsDriver{
		chaosDriver: chaosDriver{machine: cfg.Profile, opened: make(chan *chaosSession, 1)},
		requests:    make(chan spi.OpenRequest, 1),
	}
	if _, err := vault.Set(vaultCfg, vault.SetRequest{
		Name: controlsVaultAlias, Value: controlsVaultKey, AllowedRuntimes: []string{driver.ID()},
	}); err != nil {
		t.Fatal(err)
	}
	application, err := app.Compose(ctx, cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		shutdown, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if err := application.Kernel.Shutdown(shutdown); err != nil {
			t.Error(err)
		}
		application.Close()
	})
	if len(application.HookPlugins) != 1 || application.HookPlugins[0].SHA256 != cfg.PluginAllowlist[hookName] {
		t.Fatal("approved vault hook was not loaded")
	}
	application.Runtimes.MustRegister(driver)
	const auth = "chaos12-local-operator"
	daemon := transport.NewDaemonServer(cfg, application.MachineID, application.Kernel).
		WithLocalAuthToken(auth).WithEventBus(application.Bus)
	httpServer := httptest.NewServer(daemon.Handler())
	defer httpServer.Close()
	client := agentdv1connect.NewDaemonServiceClient(httpServer.Client(), httpServer.URL)

	repo := initChaosGitRepo(t, ctx, root)
	reused := filepath.Join(root, "orchestrator-worktree")
	runProfileCommand(t, ctx, repo, "git", "worktree", "add", "-b", "orchestrator", reused)
	writeControlsFile(t, filepath.Join(reused, "operator.txt"), "preserve the orchestrator's edits")
	skillSource := filepath.Join(root, "source-skill")
	if err := os.Mkdir(skillSource, 0o700); err != nil {
		t.Fatal(err)
	}
	writeControlsFile(t, filepath.Join(skillSource, "SKILL.md"), "projected from disk")
	writeControlsFile(t, filepath.Join(skillSource, "example.txt"), "skill support file")
	initialBranches := runProfileCommand(t, ctx, repo, "git", "branch", "--format=%(refname)")

	for _, tc := range []struct {
		id                                    string
		policy                                pb.WorktreeCleanupPolicy
		state                                 pb.RunState
		reuse, detach, remove, vaultAndSkills bool
	}{
		{id: "reuse", reuse: true, policy: pb.WorktreeCleanupPolicy_WORKTREE_CLEANUP_POLICY_ALWAYS, state: pb.RunState_RUN_STATE_SUCCEEDED},
		{id: "detached", detach: true, policy: pb.WorktreeCleanupPolicy_WORKTREE_CLEANUP_POLICY_ALWAYS, state: pb.RunState_RUN_STATE_SUCCEEDED, remove: true},
		{id: "success-cleanup", policy: pb.WorktreeCleanupPolicy_WORKTREE_CLEANUP_POLICY_ON_SUCCESS, state: pb.RunState_RUN_STATE_SUCCEEDED, remove: true},
		{id: "failure-kept", policy: pb.WorktreeCleanupPolicy_WORKTREE_CLEANUP_POLICY_ON_SUCCESS, state: pb.RunState_RUN_STATE_FAILED},
		{id: "failure-cleanup", policy: pb.WorktreeCleanupPolicy_WORKTREE_CLEANUP_POLICY_ALWAYS, state: pb.RunState_RUN_STATE_FAILED, remove: true},
		{id: "keep", state: pb.RunState_RUN_STATE_SUCCEEDED, vaultAndSkills: true},
	} {
		t.Run(tc.id, func(t *testing.T) {
			workdir := filepath.Join(root, tc.id+"-worktree")
			if tc.reuse {
				workdir = reused
			}
			spec := &pb.RunSpec{RunId: tc.id, RuntimeId: driver.ID(), Prompt: "exercise orchestration controls",
				Workspace: &pb.WorkspaceSpec{
					Mode: pb.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE, LocalPath: repo, WorktreePath: workdir,
					ReuseExistingWorktree: tc.reuse, DetachHead: tc.detach,
					CleanupPolicy: tc.policy, DeleteBranchOnCleanup: tc.remove,
				}}
			if tc.vaultAndSkills {
				spec.ModelProvider = &pb.ModelProviderConfig{
					ProviderId: "magpie", BaseUrl: "http://127.0.0.1:3425/v1", ApiKey: controlsVaultMarker,
					Headers: map[string]string{"Authorization": "Bearer " + controlsVaultMarker},
				}
				spec.Skills = []*pb.SkillSpec{{Name: "inline", Content: "inline skill"}, {Name: "from-disk", SourceDir: skillSource}}
			}
			started, err := client.StartRun(ctx, chaosAuth(&pb.StartRunRequest{Spec: spec}, auth))
			if err != nil {
				t.Fatal(err)
			}
			req := awaitChaos(t, driver.requests, "runtime open request")
			session := awaitChaos(t, driver.opened, "runtime session")
			cleanup := &pb.CleanupRunWorkspaceRequest{RunId: tc.id, DeleteBranch: true}
			if _, err := client.CleanupRunWorkspace(ctx, chaosAuth(cleanup, auth)); connect.CodeOf(err) != connect.CodeFailedPrecondition {
				t.Fatalf("active workspace cleanup = %v", err)
			}
			get := &pb.GetRunRequest{RunId: tc.id}
			info, err := client.GetRun(ctx, chaosAuth(get, auth))
			if err != nil || info.Msg.GetResolvedWorkdir() != workdir || req.ResolvedWorkdir != workdir ||
				info.Msg.GetWorkspaceSummary().GetManagedWorktree() == tc.reuse {
				t.Fatalf("active workspace lookup = %v, %v", info, err)
			}
			branch := info.Msg.GetWorkspaceSummary().GetCheckoutBranch()
			if tc.detach && (branch != "" || runProfileCommand(t, ctx, repo, "git", "branch", "--format=%(refname)") != initialBranches) {
				t.Fatal("detached worktree created a branch")
			}
			if tc.vaultAndSkills {
				checkControlsProjection(t, ctx, req)
				session.events <- &pb.RecordEnvelope{Payload: &pb.RecordEnvelope_SemanticEvent{SemanticEvent: &pb.SemanticEvent{
					Kind: pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA,
					Text: "provider echoed: " + req.Spec.GetModelProvider().GetApiKey(),
				}}}
			}
			session.events <- &pb.RecordEnvelope{Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
				Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL, RunState: tc.state,
				CleanupState: pb.CleanupState_CLEANUP_STATE_CONFIRMED,
			}}}
			close(session.events)
			streamID := started.Msg.GetStreamId()
			streamed := readControlsStream(t, ctx, client, auth, streamID)
			if terminal := streamed[len(streamed)-1].GetControlEvent(); terminal.GetKind() != pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL ||
				terminal.GetRunState() != tc.state {
				t.Fatalf("terminal event = %v, want %v", terminal, tc.state)
			}
			info, err = client.GetRun(ctx, chaosAuth(get, auth))
			if err != nil || info.Msg.GetWorkspaceSummary().GetManagedWorktree() == tc.reuse {
				t.Fatalf("terminal workspace lookup = %v, %v", info, err)
			}
			if tc.remove {
				waitForChaos(t, "automatic worktree removal", func(context.Context) bool {
					_, err := os.Stat(workdir)
					return errors.Is(err, os.ErrNotExist)
				})
			} else if _, err := os.Stat(workdir); err != nil {
				t.Fatalf("worktree should still be present: %v", err)
			}
			if tc.detach && runProfileCommand(t, ctx, repo, "git", "branch", "--format=%(refname)") != initialBranches {
				t.Fatal("detached run changed branches")
			}
			if tc.reuse {
				diff, err := client.GetRunDiff(ctx, chaosAuth(&pb.GetRunDiffRequest{RunId: tc.id, IncludePatch: true}, auth))
				if err != nil || !strings.Contains(diff.Msg.GetPatch(), "+preserve the orchestrator's edits") ||
					diff.Msg.GetBranch() != "orchestrator" {
					t.Fatalf("orchestrator worktree diff = %v, %v", diff, err)
				}
				result, err := client.CleanupRunWorkspace(ctx, chaosAuth(cleanup, auth))
				if err != nil || result.Msg.GetCleaned() || result.Msg.GetBranchDeleted() {
					t.Fatalf("orchestrator workspace cleanup = %v, %v", result, err)
				}
				if got, err := os.ReadFile(filepath.Join(workdir, "operator.txt")); err != nil || string(got) != "preserve the orchestrator's edits" {
					t.Fatal("orchestrator checkout was modified")
				}
			}
			if tc.vaultAndSkills {
				checkControlsRecords(t, "SubscribeEvents", streamed)
				persisted, err := application.Store.ListRecordsAfter(ctx, streamID, 0, 100)
				if err != nil {
					t.Fatal(err)
				}
				checkControlsRecords(t, "SQLite records", persisted)
				checkControlsDB(t, cfg.StateDBPath())
				waitForChaos(t, "skill projection removal", func(context.Context) bool {
					_, err := os.Stat(req.Skills.RootDir)
					return errors.Is(err, os.ErrNotExist)
				})
				if !strings.HasPrefix(branch, "agentd/") {
					t.Fatalf("expected an agentd-created branch, got %q", branch)
				}
				result, err := client.CleanupRunWorkspace(ctx, chaosAuth(cleanup, auth))
				if err != nil || !result.Msg.GetCleaned() || !result.Msg.GetBranchDeleted() {
					t.Fatalf("explicit workspace cleanup = %v, %v", result, err)
				}
				if _, err := os.Stat(workdir); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("worktree still present after explicit cleanup: %v", err)
				}
				if got := runProfileCommand(t, ctx, repo, "git", "branch", "--format=%(refname)"); strings.Contains(got, "refs/heads/"+branch) {
					t.Fatalf("explicitly cleaned branch is still registered: %s", branch)
				}
			}
		})
	}
}

func writeControlsFile(t *testing.T, path, text string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
}

func checkControlsProjection(t *testing.T, ctx context.Context, req spi.OpenRequest) {
	t.Helper()
	provider := req.Spec.GetModelProvider()
	if provider.GetApiKey() != controlsVaultKey || provider.GetProviderId() != "magpie" ||
		provider.GetBaseUrl() != "http://127.0.0.1:3425/v1" ||
		provider.GetHeaders()["Authorization"] != "Bearer "+controlsVaultKey {
		t.Fatal("runtime did not receive the resolved model provider")
	}
	if req.Spec.GetWorkspace().GetEnvVars()["MAGPIE_KEY"] != "" || req.Spec.GetRunCredentials()[controlsVaultAlias] != "" ||
		strings.Contains(req.Spec.GetSystemInstructions(), "MAGPIE_KEY") {
		t.Fatal("model provider credential was exposed through the agent's tool configuration")
	}
	if req.Skills == nil || len(req.Skills.Skills) != 2 {
		t.Fatal("runtime did not receive both projected skills")
	}
	expected := map[string]string{"inline": "inline skill", "from-disk": "projected from disk"}
	for _, skill := range req.Skills.Skills {
		rel, err := filepath.Rel(req.ResolvedWorkdir, skill.SkillFile)
		if err != nil || !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			t.Fatalf("skill was projected inside the worktree: %s", skill.SkillFile)
		}
		if content, err := os.ReadFile(skill.SkillFile); err != nil || string(content) != expected[skill.Name] {
			t.Fatalf("projected skill %q has unexpected contents: %q, %v", skill.Name, content, err)
		}
		if skill.Name == "from-disk" {
			if content, err := os.ReadFile(filepath.Join(skill.Dir, "example.txt")); err != nil || string(content) != "skill support file" {
				t.Fatalf("source skill support file was not copied: %q, %v", content, err)
			}
		}
		delete(expected, skill.Name)
	}
	if len(expected) != 0 {
		t.Fatal("a projected skill is missing")
	}
	if got := runProfileCommand(t, ctx, req.ResolvedWorkdir, "git", "status", "--porcelain", "--untracked-files=all"); strings.TrimSpace(got) != "" {
		t.Fatalf("skill projection dirtied the worktree: %q", got)
	}
}

func readControlsStream(t *testing.T, ctx context.Context, client agentdv1connect.DaemonServiceClient, token, id string) []*pb.RecordEnvelope {
	t.Helper()
	stream, err := client.SubscribeEvents(ctx, chaosAuth(&pb.SubscribeEventsRequest{StreamId: id, Follow: true}, token))
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	var records []*pb.RecordEnvelope
	for stream.Receive() {
		records = append(records, stream.Msg().GetRecord())
	}
	if err := stream.Err(); err != nil || len(records) == 0 {
		t.Fatalf("read run stream: %d records, %v", len(records), err)
	}
	return records
}

func checkControlsRecords(t *testing.T, source string, records []*pb.RecordEnvelope) {
	t.Helper()
	found := false
	for _, record := range records {
		raw, err := protojson.Marshal(record)
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(raw, []byte(controlsVaultKey)) {
			t.Fatalf("%s contains a plaintext provider credential", source)
		}
		if record.GetSemanticEvent().GetKind() == pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA {
			if !record.GetRedacted() || record.GetSemanticEvent().GetText() != "provider echoed: "+controlsVaultMarker {
				t.Fatalf("%s did not apply the named provider redaction", source)
			}
			found = true
		}
	}
	if !found {
		t.Fatalf("%s is missing the echoed provider credential event", source)
	}
}

func checkControlsDB(t *testing.T, dbPath string) {
	t.Helper()
	for _, path := range []string{dbPath, dbPath + "-wal"} {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(raw, []byte(controlsVaultKey)) {
			t.Fatal("plaintext provider credential was written to SQLite")
		}
	}
}
