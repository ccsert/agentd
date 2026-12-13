// SPDX-License-Identifier: Apache-2.0

package chaos_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"net/http"
	"net/http/cgi"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"agentd.dev/agentd/internal/app"
	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/credentials"
	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/transport"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
	"github.com/zalando/go-keyring"
)

func TestChaos14GenericGatewayAndReliability(t *testing.T) {
	gitPath, err := exec.LookPath("git")
	if err != nil {
		t.Skip("git is unavailable")
	}
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()

	cfg := config.Config{
		Profile:              "chaos14",
		DataDir:              filepath.Join(root, "daemon"),
		PluginsDir:           filepath.Join(root, "plugins"),
		RuntimesDir:          filepath.Join(root, "runtimes"),
		HooksDir:             filepath.Join(root, "hooks"),
		AllowedWorkspaceRoot: []string{root},
		LocalAuth:            true,
		MaxConcurrentRuns:    2,
		RemoteDispatchMode:   config.RemoteDispatchModeIsolatedOnly,
		PluginAllowlist:      map[string]string{},
	}

	// Provision private TLS git http-backend repo & Profile-scoped credentials.
	keyring.MockInit()
	t.Setenv("AGENTD_MASTER_KEY", strings.Repeat("01", 32))
	sourceRepo := initChaosGitRepo(t, ctx, root)
	const repoToken = "chaos14-ephemeral-repo-token-xyz"
	basicAuth := "Basic " + base64.StdEncoding.EncodeToString([]byte("git:"+repoToken))
	gitCGI := &cgi.Handler{
		Path: gitPath,
		Args: []string{"http-backend"},
		Dir:  filepath.Dir(sourceRepo),
		Env:  []string{"GIT_PROJECT_ROOT=" + filepath.Dir(sourceRepo), "GIT_HTTP_EXPORT_ALL=1"},
	}
	gitTLS := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != basicAuth {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		gitCGI.ServeHTTP(w, r)
	}))
	defer gitTLS.Close()
	caPEM := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: gitTLS.Certificate().Raw}))
	remoteRepoURL := gitTLS.URL + "/" + filepath.Base(sourceRepo)
	credPayload, err := json.Marshal(spi.RepoCredentials{
		RemoteURL:   remoteRepoURL,
		Purposes:    []spi.RepoCredentialPurpose{spi.RepoRead},
		ExpiresAt:   time.Now().Add(5 * time.Minute),
		Username:    "git",
		Password:    repoToken,
		CABundlePEM: caPEM,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := credentials.NewStore(cfg.Profile, cfg.DataDir).Set("vault:chaos14", string(credPayload)); err != nil {
		t.Fatal(err)
	}

	// Compose full agentd application with a controlled test driver.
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

	driver := &controlsDriver{
		chaosDriver: chaosDriver{machine: cfg.Profile, opened: make(chan *chaosSession, 16)},
		requests:    make(chan spi.OpenRequest, 16),
	}
	application.Runtimes.MustRegister(driver)

	// Install locked platform provider permitting per-run ephemeral api_key injection.
	if err := application.Kernel.ApplyCapabilityBundle(ctx, &pb.CapabilityBundle{
		BundleVersion: "chaos14-v1",
		ModelProviders: []*pb.ModelProviderConfig{{
			ProviderId:           "corp_gw",
			WireApi:              pb.ModelWireAPI_MODEL_WIRE_API_OPENAI_RESPONSES,
			BaseUrl:              "https://gateway.internal.test/v1",
			DefaultModel:         "generic-model-1",
			Locked:               true,
			AllowEphemeralApiKey: true,
		}},
	}); err != nil {
		t.Fatal(err)
	}

	const localToken = "chaos14-local-operator"
	daemon := transport.NewDaemonServer(cfg, application.MachineID, application.Kernel).
		WithLocalAuthToken(localToken).WithEventBus(application.Bus)
	daemonHTTP := httptest.NewServer(daemon.Handler())
	defer daemonHTTP.Close()
	client := agentdv1connect.NewDaemonServiceClient(daemonHTTP.Client(), daemonHTTP.URL)

	targetDir := filepath.Join(root, "target-dir")
	otherDir := filepath.Join(root, "other-dir")
	for _, d := range []string{targetDir, otherDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	aliasDir := filepath.Join(root, "target-alias")
	if err := os.Symlink(targetDir, aliasDir); err != nil {
		aliasDir = targetDir
	}

	const ephemeralKey = "ephemeral-gw-key-chaos14-secret"
	startLocal := func(spec *pb.RunSpec) (*pb.StartRunResponse, error) {
		req := connect.NewRequest(&pb.StartRunRequest{Spec: spec})
		req.Header().Set("Authorization", "Bearer "+localToken)
		resp, err := client.StartRun(ctx, req)
		if err != nil {
			return nil, err
		}
		return resp.Msg, nil
	}

	// Sub-gate A: locked provider requires ephemeral key, rejects base_url tamper and unresolved placeholder.
	if _, err := startLocal(&pb.RunSpec{
		RunId: "missing-key", RuntimeId: driver.ID(),
		Workspace: &pb.WorkspaceSpec{Mode: pb.WorkspaceMode_WORKSPACE_MODE_LOCAL_DIR, LocalPath: targetDir},
	}); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("missing ephemeral key: want PermissionDenied, got %v", err)
	}
	if _, err := startLocal(&pb.RunSpec{
		RunId: "tamper-url", RuntimeId: driver.ID(),
		Workspace:     &pb.WorkspaceSpec{Mode: pb.WorkspaceMode_WORKSPACE_MODE_LOCAL_DIR, LocalPath: targetDir},
		ModelProvider: &pb.ModelProviderConfig{BaseUrl: "https://evil.example/v1", ApiKey: ephemeralKey},
	}); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("tampered base_url: want PermissionDenied, got %v", err)
	}
	if _, err := startLocal(&pb.RunSpec{
		RunId: "unresolved-placeholder", RuntimeId: driver.ID(),
		Workspace:     &pb.WorkspaceSpec{Mode: pb.WorkspaceMode_WORKSPACE_MODE_LOCAL_DIR, LocalPath: targetDir},
		ModelProvider: &pb.ModelProviderConfig{ApiKey: "{{agentd:secret:missing}}"},
	}); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("unresolved placeholder: want PermissionDenied, got %v", err)
	}

	// Sub-gate B: locked ephemeral key succeeds + symlink-aware write lease without holding concurrency slot.
	if _, err := startLocal(&pb.RunSpec{
		RunId: "lease-holder", RuntimeId: driver.ID(),
		Workspace:     &pb.WorkspaceSpec{Mode: pb.WorkspaceMode_WORKSPACE_MODE_LOCAL_DIR, LocalPath: targetDir},
		ModelProvider: &pb.ModelProviderConfig{ApiKey: ephemeralKey},
	}); err != nil {
		t.Fatalf("start lease-holder: %v", err)
	}
	holderReq := awaitChaos(t, driver.requests, "holder OpenRequest")
	holderSess := awaitChaos(t, driver.opened, "holder session")
	if holderReq.Spec.GetModelProvider().GetBaseUrl() != "https://gateway.internal.test/v1" ||
		holderReq.Spec.GetModelProvider().GetApiKey() != ephemeralKey {
		t.Fatalf("unexpected merged provider: %+v", holderReq.Spec.GetModelProvider())
	}

	// Fast-fail on symlink alias when write_lock_wait_seconds == 0.
	if _, err := startLocal(&pb.RunSpec{
		RunId: "lease-busy", RuntimeId: driver.ID(),
		Workspace:     &pb.WorkspaceSpec{Mode: pb.WorkspaceMode_WORKSPACE_MODE_LOCAL_DIR, LocalPath: aliasDir},
		ModelProvider: &pb.ModelProviderConfig{ApiKey: ephemeralKey},
	}); connect.CodeOf(err) != connect.CodeResourceExhausted {
		t.Fatalf("conflicting alias run: want ResourceExhausted, got %v", err)
	}

	// Waiter on same dir must NOT consume the remaining concurrency slot (MaxConcurrentRuns=2).
	waiterDone := make(chan error, 1)
	go func() {
		_, err := startLocal(&pb.RunSpec{
			RunId: "lease-waiter", RuntimeId: driver.ID(),
			Workspace: &pb.WorkspaceSpec{
				Mode: pb.WorkspaceMode_WORKSPACE_MODE_LOCAL_DIR, LocalPath: aliasDir, WriteLockWaitSeconds: 10,
			},
			ModelProvider: &pb.ModelProviderConfig{ApiKey: ephemeralKey},
		})
		waiterDone <- err
	}()
	time.Sleep(80 * time.Millisecond)

	if _, err := startLocal(&pb.RunSpec{
		RunId: "independent-slot", RuntimeId: driver.ID(),
		Workspace:     &pb.WorkspaceSpec{Mode: pb.WorkspaceMode_WORKSPACE_MODE_LOCAL_DIR, LocalPath: otherDir},
		ModelProvider: &pb.ModelProviderConfig{ApiKey: ephemeralKey},
	}); err != nil {
		t.Fatalf("unrelated directory failed while waiter queued (waiter consumed slot?): %v", err)
	}
	indepReq := awaitChaos(t, driver.requests, "independent OpenRequest")
	indepSess := awaitChaos(t, driver.opened, "independent session")
	_ = indepReq

	// Finish holder and independent so waiter acquires the lease and starts cleanly.
	holderSess.succeed()
	if err := awaitChaos(t, waiterDone, "waiter StartRun after holder release"); err != nil {
		t.Fatalf("waiter StartRun failed: %v", err)
	}
	_ = awaitChaos(t, driver.requests, "waiter OpenRequest")
	waiterSess := awaitChaos(t, driver.opened, "waiter session")
	waiterSess.succeed()
	indepSess.succeed()
	waitForChaos(t, "local runs settled", func(context.Context) bool {
		return application.Kernel.ActiveRunCount() == 0
	})

	// Sub-gate C: Remote Attach async claim + structured start failure receipt + private TLS repo + 402 budget failure.
	completions := make(chan *pb.CompleteRunRequest, 4)
	plane := &chaosPlane{
		leaseTTL: 30,
		push: func(req *pb.PushEventsRequest) *pb.PushEventsResponse {
			var ack uint64
			for _, rec := range req.GetRecords() {
				ack = rec.GetSeq()
			}
			return &pb.PushEventsResponse{AckedSeq: ack}
		},
		complete: func(req *pb.CompleteRunRequest) *pb.CompleteRunResponse {
			completions <- req
			return &pb.CompleteRunResponse{Accepted: true}
		},
		attach: func(streamCtx context.Context, stream *connect.BidiStream[pb.AttachRequest, pb.AttachResponse]) error {
			if _, err := stream.Receive(); err != nil {
				return err
			}
			if err := stream.Send(&pb.AttachResponse{Message: &pb.AttachResponse_Heartbeat{Heartbeat: &pb.HeartbeatResponse{}}}); err != nil {
				return err
			}
			// Claim 1: missing repo credential ref -> immediate structured start failure receipt.
			badClaim := &pb.ClaimedRun{
				Spec: &pb.RunSpec{
					RunId: "remote-bad-cred", SessionId: "remote-bad-cred-sess", RuntimeId: driver.ID(),
					Workspace: &pb.WorkspaceSpec{
						Mode: pb.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE, RepoUrl: remoteRepoURL, RepoCredentialsRef: "missing-cred",
					},
					ModelProvider: &pb.ModelProviderConfig{ApiKey: ephemeralKey},
				},
				Lease: &pb.LeaseRef{RunId: "remote-bad-cred", LeaseEpoch: 1},
			}
			// Claim 2: valid private TLS repo credential ref -> clones, reports cumulative usage, terminates with 402 budget exceeded.
			goodClaim := &pb.ClaimedRun{
				Spec: &pb.RunSpec{
					RunId: "remote-good-priv", SessionId: "remote-good-priv-sess", RuntimeId: driver.ID(),
					Workspace: &pb.WorkspaceSpec{
						Mode: pb.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE, RepoUrl: remoteRepoURL, RepoCredentialsRef: "chaos14",
					},
					ModelProvider: &pb.ModelProviderConfig{ApiKey: ephemeralKey},
				},
				Lease: &pb.LeaseRef{RunId: "remote-good-priv", LeaseEpoch: 1},
			}
			for _, c := range []*pb.ClaimedRun{badClaim, goodClaim} {
				if err := stream.Send(&pb.AttachResponse{Message: &pb.AttachResponse_AssignRun{AssignRun: c}}); err != nil {
					return err
				}
			}
			for {
				if _, err := stream.Receive(); err != nil {
					return err
				}
				if err := stream.Send(&pb.AttachResponse{Message: &pb.AttachResponse_Heartbeat{Heartbeat: &pb.HeartbeatResponse{}}}); err != nil {
					return err
				}
			}
		},
	}
	planeURL := serveChaosPlane(t, plane, true, nil)
	tunnelCfg := cfg
	tunnelCfg.ControlPlaneEndpoint = planeURL
	tunnel := transport.NewTunnelClient(tunnelCfg, application.MachineID, "chaos14-cp-token", application.Kernel, application.Store, nil)
	tunnelCtx, stopTunnel := context.WithCancel(ctx)
	tunnelDone := make(chan error, 1)
	go func() { tunnelDone <- tunnel.RunLoop(tunnelCtx) }()
	t.Cleanup(func() {
		stopTunnel()
		select {
		case err := <-tunnelDone:
			if err != nil && !errors.Is(err, context.Canceled) {
				t.Errorf("tunnel loop error: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("tunnel loop did not stop cleanly")
		}
	})

	// Wait for the valid private-repo run to open, emit cumulative usage + 402 failure containing secret text to verify redaction.
	remoteReq := awaitChaos(t, driver.requests, "remote private repo OpenRequest")
	remoteSess := awaitChaos(t, driver.opened, "remote private repo session")
	if remoteSess.id != "remote-good-priv" {
		t.Fatalf("unexpected remote session id %q", remoteSess.id)
	}
	if _, err := os.Stat(filepath.Join(remoteReq.ResolvedWorkdir, "tracked.txt")); err != nil {
		t.Fatalf("expected cloned file in private repo worktree: %v", err)
	}
	remoteSess.events <- &pb.RecordEnvelope{Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
		Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_USAGE_REPORTED,
		Usage: &pb.UsageMetrics{
			InputTokens: 100, OutputTokens: 50, Source: pb.UsageSource_USAGE_SOURCE_RUNTIME_REPORTED,
			Scope: pb.UsageScope_USAGE_SCOPE_CUMULATIVE, Complete: true, ModelId: "generic-model-1", ProviderId: "corp_gw",
		},
	}}}
	remoteSess.events <- &pb.RecordEnvelope{Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
		Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_USAGE_REPORTED,
		Usage: &pb.UsageMetrics{
			InputTokens: 250, OutputTokens: 120, ReasoningTokens: 40, ContextWindowTokens: 200000, ContextUsedTokens: 12000,
			Source: pb.UsageSource_USAGE_SOURCE_RUNTIME_REPORTED, Scope: pb.UsageScope_USAGE_SCOPE_CUMULATIVE,
			Complete: true, ModelId: "generic-model-1", ProviderId: "corp_gw",
		},
	}}}
	failure := spi.ClassifyUpstreamFailure(spi.UpstreamFailureInput{
		HTTPStatus: 402,
		Body:       `{"error":{"type":"budget_exceeded","message":"spend cap hit for ` + ephemeralKey + `","request_id":"req_chaos14_402"}}`,
	})
	remoteSess.events <- &pb.RecordEnvelope{Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
		Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL, RunState: pb.RunState_RUN_STATE_FAILED, Failure: failure,
	}}}
	close(remoteSess.events)

	gotCompletions := map[string]*pb.CompleteRunRequest{}
	for len(gotCompletions) < 2 {
		c := awaitChaos(t, completions, "remote CompleteRun receipt")
		gotCompletions[c.GetRunId()] = c
	}

	bad := gotCompletions["remote-bad-cred"]
	if bad == nil || bad.GetTerminalState() != pb.RunState_RUN_STATE_FAILED ||
		bad.GetFailure().GetCode() != pb.FailureCode_FAILURE_CODE_WORKSPACE_ERROR {
		t.Fatalf("expected structured workspace start failure receipt, got %+v", bad)
	}
	good := gotCompletions["remote-good-priv"]
	if good == nil || good.GetTerminalState() != pb.RunState_RUN_STATE_FAILED {
		t.Fatalf("expected failed completion for remote-good-priv, got %+v", good)
	}
	if good.GetFailure().GetCode() != pb.FailureCode_FAILURE_CODE_BUDGET_EXCEEDED ||
		good.GetFailure().GetHttpStatus() != 402 ||
		good.GetFailure().GetUpstreamRequestId() != "req_chaos14_402" ||
		good.GetFailure().GetErrorType() != "budget_exceeded" {
		t.Fatalf("unexpected 402 failure detail: %+v", good.GetFailure())
	}
	if strings.Contains(good.GetFailure().GetMessage(), ephemeralKey) {
		t.Fatalf("ephemeral api_key leaked into CompleteRun failure message: %q", good.GetFailure().GetMessage())
	}
	if u := good.GetUsage(); u.GetInputTokens() != 250 || u.GetOutputTokens() != 120 ||
		u.GetReasoningTokens() != 40 || u.GetContextWindowTokens() != 200000 || !u.GetComplete() ||
		u.GetSource() != pb.UsageSource_USAGE_SOURCE_RUNTIME_REPORTED {
		t.Fatalf("unexpected merged usage in CompleteRun: %+v", u)
	}
}
