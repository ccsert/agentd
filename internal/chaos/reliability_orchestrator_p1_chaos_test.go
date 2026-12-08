// SPDX-License-Identifier: Apache-2.0

package chaos_test

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agentd.dev/agentd/internal/app"
	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/transport"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type chaos15Session struct {
	id         string
	stream     string
	events     chan *pb.RecordEnvelope
	answers    chan *pb.AnswerInteractionCommand
	closeOnce  sync.Once
	closedCh   chan struct{}
	nativeID   string
}

func newChaos15Session(id string) *chaos15Session {
	return &chaos15Session{
		id:       id,
		stream:   "stream-" + id,
		events:   make(chan *pb.RecordEnvelope, 64),
		answers:  make(chan *pb.AnswerInteractionCommand, 8),
		closedCh: make(chan struct{}),
		nativeID: "native-" + id,
	}
}

func (s *chaos15Session) StreamID() string                           { return s.stream }
func (s *chaos15Session) NativeSessionHandle() string                { return s.nativeID }
func (s *chaos15Session) EffectiveCapabilities() *pb.RuntimeCapabilities { return nil }
func (s *chaos15Session) Events() <-chan *pb.RecordEnvelope          { return s.events }
func (s *chaos15Session) Deliver(context.Context, string, *pb.ActorRef, *pb.DeliverInputCommand) (*pb.CommandResult, error) {
	return &pb.CommandResult{Accepted: true, DeliveryStatus: pb.DeliveryStatus_DELIVERY_STATUS_INJECTED}, nil
}
func (s *chaos15Session) Abort(context.Context, string) error { return nil }
func (s *chaos15Session) Withdraw(context.Context, string) error {
	return nil
}
func (s *chaos15Session) AnswerInteraction(_ context.Context, cmd *pb.AnswerInteractionCommand) error {
	select {
	case s.answers <- cmd:
	default:
	}
	return nil
}
func (s *chaos15Session) Close(context.Context, bool) pb.CleanupState {
	s.closeOnce.Do(func() {
		close(s.closedCh)
		close(s.events)
	})
	return pb.CleanupState_CLEANUP_STATE_CONFIRMED
}

func (s *chaos15Session) emit(env *pb.RecordEnvelope) {
	select {
	case <-s.closedCh:
	case s.events <- env:
	}
}

type chaos15Driver struct {
	id       string
	opened   chan *chaos15Session
	requests chan spi.OpenRequest
}

func (d *chaos15Driver) ID() string              { return d.id }
func (d *chaos15Driver) Source() string          { return "test" }
func (d *chaos15Driver) Family() pb.ProtocolFamily { return pb.ProtocolFamily_PROTOCOL_FAMILY_ACP }
func (d *chaos15Driver) Probe(_ context.Context, level pb.ProbeLevel) (*pb.RuntimeDescriptor, error) {
	desc := &pb.RuntimeDescriptor{
		RuntimeId:      d.id,
		DisplayName:    "Chaos 15 Runtime",
		ProtocolFamily: pb.ProtocolFamily_PROTOCOL_FAMILY_ACP,
		Installed:      true,
		Version:        "1.0.0",
		Source:         "test",
		ProbedAt:       timestamppb.Now(),
		AuthState:      pb.RuntimeAuthState_RUNTIME_AUTH_STATE_NOT_PROBED,
	}
	if level == pb.ProbeLevel_PROBE_LEVEL_ACCOUNT || level == pb.ProbeLevel_PROBE_LEVEL_MODELS {
		desc.Authenticated = true
		desc.AuthState = pb.RuntimeAuthState_RUNTIME_AUTH_STATE_AUTHENTICATED
		desc.AccountLabel = "chaos15@test.invalid"
		desc.QuotaWindows = []*pb.RuntimeQuotaWindow{{
			WindowId:    "5h",
			Label:       "5-hour rolling window",
			UsedPercent: 42.5,
			Remaining:   575,
			Limit:       1000,
			Unit:        "requests",
		}}
	}
	return desc, nil
}
func (d *chaos15Driver) OpenSession(_ context.Context, req spi.OpenRequest) (spi.RuntimeSession, error) {
	s := newChaos15Session(req.Spec.GetRunId())
	d.requests <- req
	d.opened <- s
	return s, nil
}

type chaos15Plane struct {
	agentdv1connect.UnimplementedControlPlaneServiceHandler
	mu         sync.Mutex
	heartbeats []*pb.HeartbeatRequest
}

func (p *chaos15Plane) RegisterMachine(_ context.Context, req *connect.Request[pb.RegisterMachineRequest]) (*connect.Response[pb.RegisterMachineResponse], error) {
	return connect.NewResponse(&pb.RegisterMachineResponse{
		MachineId:                req.Msg.GetMachine().GetMachineId(),
		HeartbeatIntervalSeconds: 1,
		LeaseTtlSeconds:          30,
		ServerCapabilities:       []string{"poll_only"},
	}), nil
}

func (p *chaos15Plane) Heartbeat(_ context.Context, req *connect.Request[pb.HeartbeatRequest]) (*connect.Response[pb.HeartbeatResponse], error) {
	p.mu.Lock()
	p.heartbeats = append(p.heartbeats, req.Msg)
	p.mu.Unlock()
	return connect.NewResponse(&pb.HeartbeatResponse{ServerTime: timestamppb.Now()}), nil
}

func (p *chaos15Plane) ClaimRuns(context.Context, *connect.Request[pb.ClaimRunsRequest]) (*connect.Response[pb.ClaimRunsResponse], error) {
	return connect.NewResponse(&pb.ClaimRunsResponse{}), nil
}

func (p *chaos15Plane) PollCommands(context.Context, *connect.Request[pb.PollCommandsRequest]) (*connect.Response[pb.PollCommandsResponse], error) {
	return connect.NewResponse(&pb.PollCommandsResponse{}), nil
}

func (p *chaos15Plane) SyncCapabilityBundle(context.Context, *connect.Request[pb.SyncCapabilityBundleRequest]) (*connect.Response[pb.SyncCapabilityBundleResponse], error) {
	return connect.NewResponse(&pb.SyncCapabilityBundleResponse{}), nil
}

func buildChaos15SkillTarGz(t *testing.T) ([]byte, string) {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	files := []struct {
		name string
		body string
		mode int64
	}{
		{"SKILL.md", "# Chaos 15 Remote Skill\nVerify end-to-end bundle caching.\n", 0o600},
		{"scripts/check.sh", "#!/bin/sh\necho ok\n", 0o755},
	}
	for _, f := range files {
		if err := tw.WriteHeader(&tar.Header{
			Name: f.name,
			Mode: f.mode,
			Size: int64(len(f.body)),
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write([]byte(f.body)); err != nil {
			t.Fatal(err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(buf.Bytes())
	return buf.Bytes(), hex.EncodeToString(sum[:])
}

func TestChaos15ReliabilityReadinessAndOrchestratorP1(t *testing.T) {
	gitPath, err := exec.LookPath("git")
	if err != nil {
		t.Skip("git is unavailable")
	}
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	// Isolate PATH to git so account-level ProbeAll never spawns host agent CLIs.
	binDir := filepath.Join(root, "bin")
	if err := os.MkdirAll(binDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(gitPath, filepath.Join(binDir, filepath.Base(gitPath))); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", binDir)
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()

	// Serve a remote multi-file .tar.gz skill bundle over loopback HTTP.
	bundleBytes, bundleSHA := buildChaos15SkillTarGz(t)
	var serveFail atomic.Bool
	var downloadHits atomic.Int32
	skillSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		downloadHits.Add(1)
		if serveFail.Load() {
			http.Error(w, "upstream down", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/gzip")
		_, _ = w.Write(bundleBytes)
	}))
	defer skillSrv.Close()

	// Start a minimal control plane capturing HeartbeatRequest.runtimes.
	plane := &chaos15Plane{}
	cpMux := http.NewServeMux()
	cpPath, cpHandler := agentdv1connect.NewControlPlaneServiceHandler(plane)
	cpMux.Handle(cpPath, cpHandler)
	cpSrv := httptest.NewServer(cpMux)
	defer cpSrv.Close()

	sourceRepo := initChaosGitRepo(t, ctx, root)

	cfg := config.Config{
		Profile:                       "chaos15",
		DataDir:                       filepath.Join(root, "daemon"),
		PluginsDir:                    filepath.Join(root, "plugins"),
		RuntimesDir:                   filepath.Join(root, "runtimes"),
		HooksDir:                      filepath.Join(root, "hooks"),
		AllowedWorkspaceRoot:          []string{root},
		AllowedArtifactHosts:          []string{"127.0.0.1"},
		ControlPlaneEndpoint:          cpSrv.URL,
		HeartbeatProbeLevel:           config.HeartbeatProbeLevelAccount,
		HeartbeatProbeIntervalSeconds: 60,
		LocalAuth:                     true,
		MaxConcurrentRuns:             4,
		RemoteDispatchMode:            config.RemoteDispatchModeIsolatedOnly,
		PluginAllowlist:               map[string]string{},
	}

	application, err := app.Compose(ctx, cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	closedApp := false
	closeApp := func() {
		if closedApp {
			return
		}
		closedApp = true
		shutdown, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		_ = application.Kernel.Shutdown(shutdown)
		application.Close()
	}
	t.Cleanup(closeApp)

	drv := &chaos15Driver{
		id:       "chaos15-runtime",
		opened:   make(chan *chaos15Session, 16),
		requests: make(chan spi.OpenRequest, 16),
	}
	application.Runtimes.MustRegister(drv)

	// 1. Live Heartbeat Runtime Readiness Snapshot (non-blocking cache + account auth_state + quota_windows).
	tunnelCtx, stopTunnel := context.WithCancel(ctx)
	tunnel := transport.NewTunnelClient(cfg, application.MachineID, "tok", application.Kernel, application.Store, nil)
	tunnelDone := make(chan error, 1)
	go func() { tunnelDone <- tunnel.RunLoop(tunnelCtx) }()
	waitForChaos(t, "heartbeat with account runtime readiness & quota windows", func(context.Context) bool {
		plane.mu.Lock()
		defer plane.mu.Unlock()
		for _, hb := range plane.heartbeats {
			for _, rt := range hb.GetRuntimes() {
				if rt.GetRuntimeId() == drv.id &&
					rt.GetAuthState() == pb.RuntimeAuthState_RUNTIME_AUTH_STATE_AUTHENTICATED &&
					rt.GetProbedAt() != nil &&
					len(rt.GetQuotaWindows()) == 1 &&
					rt.GetQuotaWindows()[0].GetWindowId() == "5h" {
					return true
				}
			}
		}
		return false
	})
	stopTunnel()
	<-tunnelDone

	// 2. Active Idle Watchdog fires FAILURE_CODE_IDLE_TIMEOUT when stream stalls.
	if _, err := application.Kernel.StartRun(ctx, &pb.RunSpec{
		RunId:              "c15-idle-stall",
		RuntimeId:          drv.id,
		Prompt:             "stall test",
		IdleTimeoutSeconds: 1,
	}, 0); err != nil {
		t.Fatal(err)
	}
	<-drv.requests
	s1 := <-drv.opened
	s1.emit(&pb.RecordEnvelope{Payload: &pb.RecordEnvelope_ControlEvent{
		ControlEvent: &pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_SESSION_OPENED},
	}})
	waitForChaos(t, "idle watchdog terminal", func(checkCtx context.Context) bool {
		run, err := application.Kernel.GetRun(checkCtx, "c15-idle-stall")
		return err == nil && run.GetState() == pb.RunState_RUN_STATE_FAILED
	})
	run1, err := application.Kernel.GetRun(ctx, "c15-idle-stall")
	if err != nil {
		t.Fatal(err)
	}
	if run1.GetFailure().GetCode() != pb.FailureCode_FAILURE_CODE_IDLE_TIMEOUT || !run1.GetFailure().GetRetryable() ||
		run1.GetFailure().GetDetails()["watchdog_phase"] != "active" {
		t.Fatalf("unexpected idle watchdog failure: %+v", run1.GetFailure())
	}

	// 3. Tool-aware pause + Interaction TTL auto-deny (does NOT fire idle timeout during tool or pending interaction).
	if _, err := application.Kernel.StartRun(ctx, &pb.RunSpec{
		RunId:                     "c15-tool-interaction",
		RuntimeId:                 drv.id,
		Prompt:                    "tool + interaction test",
		IdleTimeoutSeconds:        1,
		ToolIdleTimeoutSeconds:    0,
		InteractionTimeoutSeconds: 1,
	}, 0); err != nil {
		t.Fatal(err)
	}
	<-drv.requests
	s2 := <-drv.opened
	s2.emit(&pb.RecordEnvelope{Payload: &pb.RecordEnvelope_SemanticEvent{
		SemanticEvent: &pb.SemanticEvent{
			Kind:       pb.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_STARTED,
			ToolCallId: "tc-1",
			ToolName:   "build",
		},
	}})
	time.Sleep(1250 * time.Millisecond) // Longer than idle_timeout_seconds=1, must survive while tool is open!
	s2.emit(&pb.RecordEnvelope{Payload: &pb.RecordEnvelope_SemanticEvent{
		SemanticEvent: &pb.SemanticEvent{
			Kind:       pb.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_COMPLETED,
			ToolCallId: "tc-1",
			ToolName:   "build",
		},
	}})
	s2.emit(&pb.RecordEnvelope{Payload: &pb.RecordEnvelope_ControlEvent{
		ControlEvent: &pb.ControlEvent{
			Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED,
			Interaction: &pb.InteractionRequest{
				RequestId: "req-ttl-1",
				Kind:      "approval",
				Prompt:    "Proceed?",
			},
		},
	}})
	answer := awaitChaosWithin(t, s2.answers, 5*time.Second, "interaction TTL auto-deny")
	if answer.GetRequestId() != "req-ttl-1" || answer.GetApproved() {
		t.Fatalf("expected auto-deny for req-ttl-1, got %+v", answer)
	}
	s2.emit(&pb.RecordEnvelope{Payload: &pb.RecordEnvelope_ControlEvent{
		ControlEvent: &pb.ControlEvent{
			Kind:     pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL,
			RunState: pb.RunState_RUN_STATE_SUCCEEDED,
		},
	}})
	waitForChaos(t, "tool+interaction run succeeded", func(checkCtx context.Context) bool {
		run, err := application.Kernel.GetRun(checkCtx, "c15-tool-interaction")
		return err == nil && run.GetState() == pb.RunState_RUN_STATE_SUCCEEDED
	})

	// 4. Remote multi-file Skill bundle + Pre-cleanup Diff Stats (cleanup_policy=ALWAYS) + Strict output_schema PASS.
	const schemaJSON = `{"type":"object","required":["status","count"],"properties":{"status":{"const":"ok"},"count":{"type":"integer","minimum":1}},"additionalProperties":false}`
	if _, err := application.Kernel.StartRun(ctx, &pb.RunSpec{
		RunId:     "c15-skill-diff-schema-ok",
		RuntimeId: drv.id,
		Prompt:    "modify repo and emit structured JSON",
		Workspace: &pb.WorkspaceSpec{
			Mode:          pb.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE,
			RepoUrl:       sourceRepo,
			BaseRef:       "HEAD",
			CleanupPolicy: pb.WorktreeCleanupPolicy_WORKTREE_CLEANUP_POLICY_ALWAYS,
		},
		Skills: []*pb.SkillSpec{{
			Name:    "remote_qa",
			Version: "2.0.0",
			BundleTransfer: &pb.ArtifactTransferTarget{
				DownloadUrl:    skillSrv.URL + "/qa.tar.gz",
				ExpectedSha256: bundleSHA,
			},
		}},
		OutputSchemaJson:   schemaJSON,
		StrictOutputSchema: true,
	}, 0); err != nil {
		t.Fatal(err)
	}
	req3 := <-drv.requests
	s3 := <-drv.opened
	if req3.Skills == nil || len(req3.Skills.Skills) != 1 || req3.Skills.Skills[0].SourceKind != "remote_bundle" {
		t.Fatalf("expected remote_bundle skill materialization, got %+v", req3.Skills)
	}
	// Commit a change to tracked.txt so pre-cleanup diff_stats captures real file diff
	// and CleanupPolicy=ALWAYS cleanly removes the worktree afterwards.
	if err := os.WriteFile(filepath.Join(req3.ResolvedWorkdir, "tracked.txt"), []byte("base\nupdated by chaos15\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, gitArgs := range [][]string{
		{"config", "user.name", "Chaos Test"},
		{"config", "user.email", "chaos@test.invalid"},
		{"add", "tracked.txt"},
		{"commit", "-m", "chaos15 change"},
	} {
		cmd := exec.CommandContext(ctx, gitPath, gitArgs...)
		cmd.Dir = req3.ResolvedWorkdir
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v failed: %v\n%s", gitArgs, err, out)
		}
	}
	s3.emit(&pb.RecordEnvelope{Payload: &pb.RecordEnvelope_SemanticEvent{
		SemanticEvent: &pb.SemanticEvent{
			Kind: pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA,
			Text: "Completed.\n```json\n{\"status\":\"ok\",\"count\":3}\n```\n",
		},
	}})
	s3.emit(&pb.RecordEnvelope{Payload: &pb.RecordEnvelope_ControlEvent{
		ControlEvent: &pb.ControlEvent{
			Kind:     pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL,
			RunState: pb.RunState_RUN_STATE_SUCCEEDED,
		},
	}})
	waitForChaos(t, "skill+diff+schema run finished & worktree cleaned", func(checkCtx context.Context) bool {
		run, err := application.Kernel.GetRun(checkCtx, "c15-skill-diff-schema-ok")
		if err != nil || run.GetState() != pb.RunState_RUN_STATE_SUCCEEDED {
			return false
		}
		_, statErr := os.Stat(req3.ResolvedWorkdir)
		return os.IsNotExist(statErr)
	})
	run3, err := application.Kernel.GetRun(ctx, "c15-skill-diff-schema-ok")
	if err != nil {
		t.Fatal(err)
	}
	if len(run3.GetAppliedSkills()) != 1 || run3.GetAppliedSkills()[0].GetSourceKind() != "remote_bundle" ||
		run3.GetAppliedSkills()[0].GetVersion() != "2.0.0" || run3.GetAppliedSkills()[0].GetFileCount() != 2 {
		t.Fatalf("unexpected applied_skills: %+v", run3.GetAppliedSkills())
	}
	if ds := run3.GetWorkspaceSummary().GetDiffStats(); ds == nil || ds.GetFilesChanged() < 1 || !ds.GetDirty() || ds.GetAdditions() < 1 {
		t.Fatalf("expected pre-cleanup diff_stats preserved after ALWAYS cleanup, got %+v", ds)
	}
	if so := run3.GetStructuredOutput(); so == nil || !so.GetValidated() || !so.GetValid() || !strings.Contains(so.GetJsonPayload(), `"count":3`) {
		t.Fatalf("unexpected structured_output: %+v", so)
	}

	// 5. Cache hit even when remote server is down + Strict output_schema FAILURE.
	serveFail.Store(true)
	if _, err := application.Kernel.StartRun(ctx, &pb.RunSpec{
		RunId:     "c15-skill-cache-schema-fail",
		RuntimeId: drv.id,
		Prompt:    "bad structured output",
		Skills: []*pb.SkillSpec{{
			Name:    "remote_qa",
			Version: "2.0.0",
			BundleTransfer: &pb.ArtifactTransferTarget{
				DownloadUrl:    skillSrv.URL + "/qa.tar.gz",
				ExpectedSha256: bundleSHA,
			},
		}},
		OutputSchemaJson:   schemaJSON,
		StrictOutputSchema: true,
	}, 0); err != nil {
		t.Fatal(err)
	}
	req4 := <-drv.requests
	s4 := <-drv.opened
	if req4.Skills == nil || req4.Skills.Skills[0].SourceKind != "remote_bundle_cached" {
		t.Fatalf("expected remote_bundle_cached hit, got %+v", req4.Skills)
	}
	if downloadHits.Load() != 1 {
		t.Fatalf("expected exactly 1 HTTP download across both runs, got %d", downloadHits.Load())
	}
	s4.emit(&pb.RecordEnvelope{Payload: &pb.RecordEnvelope_SemanticEvent{
		SemanticEvent: &pb.SemanticEvent{
			Kind: pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA,
			Text: `{"status":"wrong","count":0}`,
		},
	}})
	s4.emit(&pb.RecordEnvelope{Payload: &pb.RecordEnvelope_ControlEvent{
		ControlEvent: &pb.ControlEvent{
			Kind:     pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL,
			RunState: pb.RunState_RUN_STATE_SUCCEEDED,
		},
	}})
	waitForChaos(t, "strict output_schema failure", func(checkCtx context.Context) bool {
		run, err := application.Kernel.GetRun(checkCtx, "c15-skill-cache-schema-fail")
		return err == nil && run.GetState() == pb.RunState_RUN_STATE_FAILED
	})
	run4, err := application.Kernel.GetRun(ctx, "c15-skill-cache-schema-fail")
	if err != nil {
		t.Fatal(err)
	}
	if run4.GetFailure().GetCode() != pb.FailureCode_FAILURE_CODE_OUTPUT_SCHEMA_INVALID ||
		run4.GetStructuredOutput().GetValid() {
		t.Fatalf("expected OUTPUT_SCHEMA_INVALID failure, got failure=%+v output=%+v", run4.GetFailure(), run4.GetStructuredOutput())
	}

	// 6. SSRF host rejection for disallowed skill bundle host.
	if _, err := application.Kernel.StartRun(ctx, &pb.RunSpec{
		RunId:     "c15-skill-ssrf",
		RuntimeId: drv.id,
		Prompt:    "ssrf",
		Skills: []*pb.SkillSpec{{
			Name: "bad_host",
			BundleTransfer: &pb.ArtifactTransferTarget{
				DownloadUrl:    "https://disallowed.example.invalid/skill.tar.gz",
				ExpectedSha256: bundleSHA,
			},
		}},
	}, 0); err == nil {
		t.Fatal("expected disallowed skill bundle host to be rejected")
	}

	// 7. Inventory & GC reclaim stale skill cache and bare repo cache.
	inv, err := application.Kernel.ListManagedArtifacts(ctx, &pb.ListManagedArtifactsRequest{Limit: 100})
	if err != nil {
		t.Fatal(err)
	}
	var sawSkillCache, sawRepoCache bool
	oldTime := time.Now().Add(-2 * time.Hour)
	for _, a := range inv.GetArtifacts() {
		switch a.GetKind() {
		case pb.ManagedArtifactKind_MANAGED_ARTIFACT_KIND_SKILL_CACHE:
			sawSkillCache = true
			_ = os.Chtimes(a.GetPath(), oldTime, oldTime)
		case pb.ManagedArtifactKind_MANAGED_ARTIFACT_KIND_REPO_CACHE:
			sawRepoCache = true
			_ = os.Chtimes(a.GetPath(), oldTime, oldTime)
			_ = os.Chtimes(filepath.Join(a.GetPath(), "HEAD"), oldTime, oldTime)
			_ = os.Chtimes(filepath.Join(a.GetPath(), "FETCH_HEAD"), oldTime, oldTime)
		}
	}
	if !sawSkillCache || !sawRepoCache {
		t.Fatalf("expected both SKILL_CACHE and REPO_CACHE in inventory, got skill=%v repo=%v", sawSkillCache, sawRepoCache)
	}
	gcRes, err := application.Kernel.RunGC(ctx, &pb.RunGCRequest{
		OlderThanSeconds: 60,
		PruneWorktrees:   true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if gcRes.GetPrunedSkillCaches() < 1 || gcRes.GetPrunedRepoCaches() < 1 || gcRes.GetFreedBytes() <= 0 {
		t.Fatalf("expected both caches reclaimed by GC, got %+v", gcRes)
	}

	// 8. Unclean Crash Reconciliation produces DIRTY_WORKSPACE RecoveryHandoff on restart.
	if _, err := application.Kernel.StartRun(ctx, &pb.RunSpec{
		RunId:     "c15-crash-dirty",
		RuntimeId: drv.id,
		Prompt:    "dirty worktree before crash",
		Workspace: &pb.WorkspaceSpec{
			Mode:          pb.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE,
			RepoUrl:       sourceRepo,
			BaseRef:       "HEAD",
			CleanupPolicy: pb.WorktreeCleanupPolicy_WORKTREE_CLEANUP_POLICY_KEEP,
		},
	}, 0); err != nil {
		t.Fatal(err)
	}
	reqCrash := <-drv.requests
	sCrash := <-drv.opened
	if err := os.WriteFile(filepath.Join(reqCrash.ResolvedWorkdir, "tracked.txt"), []byte("uncommitted crash edit\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	sCrash.emit(&pb.RecordEnvelope{Payload: &pb.RecordEnvelope_SemanticEvent{
		SemanticEvent: &pb.SemanticEvent{
			Kind:       pb.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_STARTED,
			ToolCallId: "tc-crash",
			ToolName:   "edit_file",
		},
	}})
	waitForChaos(t, "WAL persisted before simulated crash", func(checkCtx context.Context) bool {
		r, err := application.Kernel.GetRun(checkCtx, "c15-crash-dirty")
		return err == nil && r.GetLatestSeq() >= 1
	})
	// Simulate unclean daemon termination by closing SQLite directly without Kernel.Shutdown,
	// leaving c15-crash-dirty stuck in RUN_STATE_RUNNING in state.db.
	// First close session cleanly in-process? No: mark DB closed after stopping driver would persist terminal,
	// so instead seed a clean interrupted state in a fresh DB row or close store directly:
	// Safer for -race: shut down application first, re-open state.db? Even cleaner: write a dirty
	// worktree run via store after closing app so there are zero concurrent goroutine races on SQLite!
	sCrash.emit(&pb.RecordEnvelope{Payload: &pb.RecordEnvelope_ControlEvent{
		ControlEvent: &pb.ControlEvent{
			Kind:     pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL,
			RunState: pb.RunState_RUN_STATE_SUCCEEDED,
		},
	}})
	waitForChaos(t, "c15-crash-dirty baseline finished", func(checkCtx context.Context) bool {
		r, err := application.Kernel.GetRun(checkCtx, "c15-crash-dirty")
		return err == nil && r.GetState() == pb.RunState_RUN_STATE_SUCCEEDED
	})
	// Flip run back to RUNNING in SQLite directly (exact state left after SIGKILL!) before composing fresh app.
	closeApp()
	db, err := sql.Open("sqlite", cfg.StateDBPath())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE runs SET state = 'running', completed_at = NULL WHERE run_id = 'c15-crash-dirty'`); err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	restarted, err := app.Compose(ctx, cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		shutdown, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		_ = restarted.Kernel.Shutdown(shutdown)
		restarted.Close()
	})
	recovered, err := restarted.Kernel.GetRun(ctx, "c15-crash-dirty")
	if err != nil {
		t.Fatal(err)
	}
	if recovered.GetState() != pb.RunState_RUN_STATE_UNKNOWN_RECONCILING {
		t.Fatalf("expected UNKNOWN_RECONCILING after crash restart, got %v", recovered.GetState())
	}
	handoff := recovered.GetRecoveryHandoff()
	if handoff == nil ||
		handoff.GetClassification() != pb.RecoveryClassification_RECOVERY_CLASSIFICATION_DIRTY_WORKSPACE ||
		!handoff.GetWorkspaceDirty() ||
		handoff.GetFilesChanged() < 1 ||
		handoff.GetRecommendation() != "inspect_diff_before_retry" {
		t.Fatalf("unexpected recovery_handoff after restart: %+v", handoff)
	}
}
