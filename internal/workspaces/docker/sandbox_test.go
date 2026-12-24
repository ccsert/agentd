package docker

import (
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
)

func TestSandboxMountsLimitsExecAndNetworking(t *testing.T) {
	root := t.TempDir()
	allowedRoot := filepath.Join(root, "roots")
	teamDir := filepath.Join(allowedRoot, "team-alpha")
	outsideDir := filepath.Join(root, "outside")
	stagingRoot := filepath.Join(root, "staging")
	for _, d := range []string{
		teamDir, outsideDir,
		filepath.Join(stagingRoot, "cfg"),
		filepath.Join(stagingRoot, "skills"),
		filepath.Join(stagingRoot, "session"),
		filepath.Join(stagingRoot, "tmp"),
	} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}

	p, fake := newFakeProvider(t, Options{
		WorkspacesDir:    filepath.Join(root, "workspaces"),
		AllowedHostRoots: []string{allowedRoot},
		DefaultImage:     "registry.internal/agentd:v1",
		AllowedImages:    []string{"registry.internal/agentd:*"},
		DefaultRuntime:   "runc",
		AllowedRuntimes:  []string{"runc", "runsc"},
		DefaultNetworkMode: "agentd-shared",
		AllowedNetworks:  []string{"bridge", "agentd-shared", "none"},
		AllowHostGateway: true,
		ContainerUser:    "1000:1000",
		MaxMemoryMB:      4096,
		MaxCPUs:          4,
		MaxPidsLimit:     512,
		ProxyEnv:         map[string]string{"HTTPS_PROXY": "http://proxy.internal:8080"},
	})

	staging := spi.SandboxStagingPaths{
		RunID:          "run-alpha-1",
		ConfigDir:      filepath.Join(stagingRoot, "cfg"),
		SkillsDir:      filepath.Join(stagingRoot, "skills"),
		SessionDir:     filepath.Join(stagingRoot, "session"),
		TmpDir:         filepath.Join(stagingRoot, "tmp"),
		SkillsReadOnly: true,
	}
	ctx := spi.WithSandboxStaging(t.Context(), staging)

	spec := &pb.WorkspaceSpec{
		Mode:           pb.WorkspaceMode_WORKSPACE_MODE_DOCKER,
		ContainerImage: "registry.internal/agentd:v2",
		NetworkMode:    "agentd-shared",
		Sandbox: &pb.ContainerSandboxSpec{
			ContainerRuntime: "runsc",
			Limits:           &pb.ContainerResourceLimits{MemoryMb: 2048, Cpus: 2, PidsLimit: 256, ReadOnlyRootfs: proto.Bool(true)},
			ExtraMounts: []*pb.SandboxMount{
				{HostPath: teamDir, ContainerPath: "/shared", ReadOnly: true},
			},
			LifecycleMode: pb.SandboxLifecycleMode_SANDBOX_LIFECYCLE_MODE_PER_RUN,
		},
	}
	prepared, err := p.Prepare(ctx, "sess-alpha", spec)
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	if prepared.Sandbox == nil {
		t.Fatal("expected SandboxExecutor on PreparedWorkspace")
	}

	calls := readCalls(t, fake)
	runArgs := calls[1].Args
	for flag, want := range map[string]string{
		"--runtime":  "runsc",
		"--network":  "agentd-shared",
		"--user":     "1000:1000",
		"--memory":   "2048m",
		"--cpus":     "2.00",
		"--pids-limit": "256",
		"--add-host": "host.docker.internal:host-gateway",
	} {
		if got := flagValue(runArgs, flag); got != want {
			t.Errorf("%s = %q, want %q", flag, got, want)
		}
	}
	if !slices.Contains(runArgs, "--read-only") {
		t.Fatal("expected --read-only rootfs")
	}
	joined := strings.Join(runArgs, "\n")
	for _, wantMount := range []string{
		"target=/run/agentd/cfg",
		"target=/run/agentd/skills,readonly",
		"target=/run/agentd/session",
		"target=/run/agentd/tmp",
		"target=/shared,readonly",
	} {
		if !strings.Contains(joined, wantMount) {
			t.Fatalf("expected mount %q in docker run args:\n%s", wantMount, joined)
		}
	}

	// Execute a command inside the container and confirm secret env stays out of argv.
	const execSecret = "top-secret-exec-token-xyz"
	proc, err := prepared.Sandbox.StartProcess(t.Context(), spi.SandboxProcessSpec{
		Binary: "codex",
		Args:   []string{"app-server"},
		Env:    map[string]string{"EXEC_SECRET": execSecret},
	})
	if err != nil {
		t.Fatalf("StartProcess: %v", err)
	}
	_, _ = io.WriteString(proc.Stdin(), "hello")
	_ = proc.Stdin().Close()
	outBytes, _ := io.ReadAll(proc.Stdout())
	_ = proc.Wait()
	outStr := string(outBytes)
	if !strings.Contains(outStr, "EXEC_OK|TOKEN="+execSecret) || !strings.Contains(outStr, "ECHO=hello") {
		t.Fatalf("unexpected docker exec output: %q", outStr)
	}
	if strings.Contains(outStr, "EXEC_SECRET="+execSecret) {
		t.Fatalf("secret leaked into docker exec argv: %q", outStr)
	}

	// Reject outside mount, reserved mount target, disallowed image/runtime, and excess limits.
	rejectCases := []*pb.WorkspaceSpec{
		{ContainerImage: "docker.io/evil:latest"},
		{ContainerImage: "registry.internal/agentd:v2", Sandbox: &pb.ContainerSandboxSpec{ContainerRuntime: "kata"}},
		{ContainerImage: "registry.internal/agentd:v2", Sandbox: &pb.ContainerSandboxSpec{Limits: &pb.ContainerResourceLimits{MemoryMb: 8192}}},
		{ContainerImage: "registry.internal/agentd:v2", Sandbox: &pb.ContainerSandboxSpec{ExtraMounts: []*pb.SandboxMount{{HostPath: outsideDir, ContainerPath: "/shared"}}}},
		{ContainerImage: "registry.internal/agentd:v2", Sandbox: &pb.ContainerSandboxSpec{ExtraMounts: []*pb.SandboxMount{{HostPath: teamDir, ContainerPath: "/run/agentd/cfg"}}}},
	}
	for i, bad := range rejectCases {
		if _, err := p.Prepare(ctx, "sess-bad", bad); err == nil {
			t.Errorf("rejectCase[%d] unexpectedly succeeded", i)
		}
	}
}

func TestSandboxPerSessionIdleReclaimProvisionAndOrphanReap(t *testing.T) {
	root := t.TempDir()
	p, fake := newFakeProvider(t, Options{
		WorkspacesDir:         filepath.Join(root, "workspaces"),
		DefaultImage:          "registry.internal/agentd:v1",
		MaxSandboxContainers:  4,
		DefaultSessionIdleTTL: 2 * time.Second,
	})

	// PER_SESSION parks container on Cleanup and reclaims once TTL expires.
	prepared, err := p.Prepare(t.Context(), "sess-idle", &pb.WorkspaceSpec{
		Sandbox: &pb.ContainerSandboxSpec{
			LifecycleMode:  pb.SandboxLifecycleMode_SANDBOX_LIFECYCLE_MODE_PER_SESSION,
			IdleTtlSeconds: 1,
		},
	})
	if err != nil {
		t.Fatalf("Prepare PER_SESSION: %v", err)
	}
	if err := p.Cleanup(t.Context(), "sess-idle", prepared); err != nil {
		t.Fatalf("Cleanup PER_SESSION: %v", err)
	}
	active, limit, _ := p.SandboxMetrics(t.Context())
	if active != 1 || limit != 4 {
		t.Fatalf("expected parked idle container counted in SandboxMetrics, got active=%d limit=%d", active, limit)
	}
	reclaimed, err := p.ReclaimIdle(t.Context(), time.Now().Add(5*time.Second))
	if err != nil || reclaimed != 1 {
		t.Fatalf("ReclaimIdle = (%d, %v), want 1", reclaimed, err)
	}

	// Provision standby + CloseSandboxes cleanup.
	provRes, err := p.Provision(t.Context(), spi.SandboxProvisionRequest{
		ContainerImage: "registry.internal/agentd:v1",
		Count:          2,
		TTL:            time.Minute,
		PullIfMissing:  true,
	})
	if err != nil || !provRes.Accepted || provRes.PreparedCount != 2 {
		t.Fatalf("Provision = (%+v, %v)", provRes, err)
	}
	if err := p.CloseSandboxes(t.Context()); err != nil {
		t.Fatalf("CloseSandboxes: %v", err)
	}

	// Orphan reaping removes untracked containers owned by this profile.
	writeJSON(t, fakeStatePath(fake, "agentd-sb-orphan"), fakeContainer{
		Running: true,
		Labels:  map[string]string{"agentd.managed": "true", "agentd.owner": p.owner},
	})
	reaped, err := p.ReapOrphans(t.Context(), nil)
	if err != nil || reaped != 1 {
		t.Fatalf("ReapOrphans = (%d, %v), want 1", reaped, err)
	}

	// ProbeImageRuntimes caches by immutable image digest.
	t.Setenv(fakeCaseEnv, "")
	p2, fake2 := newFakeProvider(t, Options{WorkspacesDir: t.TempDir(), DefaultImage: "registry.internal/agentd:v1"})
	// Fake CLI `run` succeeds and prints fakeID, so codex probe returns installed=true and caches by digest.
	first, err := p2.ProbeImageRuntimes(t.Context(), "registry.internal/agentd:v1", []string{"codex"})
	if err != nil || len(first) != 1 || !first[0].Installed || first[0].ImageDigest != "sha256:1111222233334444" {
		t.Fatalf("first ProbeImageRuntimes = (%+v, %v)", first, err)
	}
	callsAfterFirst := len(readCalls(t, fake2))
	second, err := p2.ProbeImageRuntimes(t.Context(), "registry.internal/agentd:v1", []string{"codex"})
	if err != nil || len(second) != 1 || !second[0].Installed {
		t.Fatalf("second ProbeImageRuntimes = (%+v, %v)", second, err)
	}
	// Second call only runs `image inspect` to verify digest, never `docker run` again.
	if len(readCalls(t, fake2)) != callsAfterFirst+1 {
		t.Fatalf("expected cached probe without extra docker run: calls %d -> %d", callsAfterFirst, len(readCalls(t, fake2)))
	}
}

func TestSandboxReadOnlyRootfsOptOut(t *testing.T) {
	p := NewWithOptions(Options{WorkspacesDir: t.TempDir()})
	// Nil limits or omitted ReadOnlyRootfs keeps secure default true.
	if lim, err := p.resolveLimits(nil); err != nil || !lim.readOnlyRootfs {
		t.Fatalf("nil limits: %+v %v", lim, err)
	}
	if lim, err := p.resolveLimits(&pb.ContainerResourceLimits{MemoryMb: 512}); err != nil || !lim.readOnlyRootfs {
		t.Fatalf("omitted read_only_rootfs should stay true: %+v %v", lim, err)
	}
	// Explicit false opts out cleanly.
	if lim, err := p.resolveLimits(&pb.ContainerResourceLimits{MemoryMb: 512, ReadOnlyRootfs: proto.Bool(false)}); err != nil || lim.readOnlyRootfs {
		t.Fatalf("explicit false read_only_rootfs should disable read-only: %+v %v", lim, err)
	}
}

func TestSandboxCAAndProxyEnvMirroring(t *testing.T) {
	root := t.TempDir()
	caFile := filepath.Join(root, "corp-ca.pem")
	if err := os.WriteFile(caFile, []byte("-----BEGIN CERTIFICATE-----\nTEST\n-----END CERTIFICATE-----\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	p, fake := newFakeProvider(t, Options{
		WorkspacesDir: filepath.Join(root, "ws"),
		DefaultImage:  "registry.internal/agentd:v1",
		CABundlePath:  caFile,
		ProxyEnv: map[string]string{
			"HTTPS_PROXY": "http://proxy.corp:8080",
			"NO_PROXY":    "localhost,127.0.0.1,.corp.internal",
		},
	})
	if _, err := p.Prepare(t.Context(), "sess-ca-proxy", &pb.WorkspaceSpec{Mode: pb.WorkspaceMode_WORKSPACE_MODE_DOCKER}); err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	calls := readCalls(t, fake)
	var runCall *fakeCall
	for i := range calls {
		if len(calls[i].Args) > 0 && calls[i].Args[0] == "run" {
			runCall = &calls[i]
			break
		}
	}
	if runCall == nil {
		t.Fatalf("expected docker run call, got %+v", calls)
	}
	for _, caKey := range []string{"SSL_CERT_FILE", "NODE_EXTRA_CA_CERTS", "GIT_SSL_CAINFO", "CURL_CA_BUNDLE", "REQUESTS_CA_BUNDLE"} {
		if runCall.Env[caKey] != containerCABundleTarget {
			t.Errorf("%s = %q, want %q", caKey, runCall.Env[caKey], containerCABundleTarget)
		}
	}
	for k, want := range map[string]string{
		"HTTPS_PROXY": "http://proxy.corp:8080",
		"https_proxy": "http://proxy.corp:8080",
		"NO_PROXY":    "localhost,127.0.0.1,.corp.internal",
		"no_proxy":    "localhost,127.0.0.1,.corp.internal",
	} {
		if runCall.Env[k] != want {
			t.Errorf("proxy env %s = %q, want %q", k, runCall.Env[k], want)
		}
	}
}

func TestSandboxConcurrentCapacityLimitAndIdleEviction(t *testing.T) {
	p, _ := newFakeProvider(t, Options{
		WorkspacesDir:        t.TempDir(),
		DefaultImage:         "registry.internal/agentd:v1",
		MaxSandboxContainers: 2,
	})
	t.Setenv(fakeCaseEnv, "unique-id")

	// Fill capacity with 2 standby containers first.
	res, err := p.Provision(t.Context(), spi.SandboxProvisionRequest{
		ContainerImage: "registry.internal/agentd:v1",
		Count:          2,
		TTL:            time.Minute,
	})
	if err != nil || res.PreparedCount != 2 {
		t.Fatalf("Provision standbys = (%+v, %v), want 2", res, err)
	}

	// Launch 6 concurrent Prepares; standbys must be evicted automatically and
	// strict max_sandbox_containers=2 must prevent any TOCTOU overshoot.
	const callers = 6
	type outcome struct {
		sess string
		ws   spi.PreparedWorkspace
		err  error
	}
	results := make([]outcome, callers)
	var wg sync.WaitGroup
	for i := range callers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			sid := "conc-sess-" + string(rune('a'+idx))
			ws, err := p.Prepare(t.Context(), sid, &pb.WorkspaceSpec{
				Mode: pb.WorkspaceMode_WORKSPACE_MODE_DOCKER,
				Sandbox: &pb.ContainerSandboxSpec{
					LifecycleMode:  pb.SandboxLifecycleMode_SANDBOX_LIFECYCLE_MODE_PER_SESSION,
					IdleTtlSeconds: 60,
				},
			})
			results[idx] = outcome{sess: sid, ws: ws, err: err}
		}(i)
	}
	wg.Wait()

	var succeeded []outcome
	var limitErrs int
	for _, r := range results {
		if r.err == nil {
			succeeded = append(succeeded, r)
		} else if strings.Contains(r.err.Error(), "sandbox container limit (2) reached") {
			limitErrs++
		} else {
			t.Fatalf("unexpected prepare error: %v", r.err)
		}
	}
	if len(succeeded) != 2 || limitErrs != callers-2 {
		t.Fatalf("concurrent capacity enforcement: succeeded=%d limitErrs=%d, want 2 and %d", len(succeeded), limitErrs, callers-2)
	}
	if active, limit, _ := p.SandboxMetrics(t.Context()); active != 2 || limit != 2 {
		t.Fatalf("SandboxMetrics = (%d, %d), want (2, 2)", active, limit)
	}

	// Park one PER_SESSION container as idle; a new session must evict it cleanly instead of failing.
	if err := p.Cleanup(t.Context(), succeeded[0].sess, succeeded[0].ws); err != nil {
		t.Fatalf("Cleanup to idle: %v", err)
	}
	ws3, err := p.Prepare(t.Context(), "conc-sess-replacement", &pb.WorkspaceSpec{
		Mode: pb.WorkspaceMode_WORKSPACE_MODE_DOCKER,
		Sandbox: &pb.ContainerSandboxSpec{
			LifecycleMode: pb.SandboxLifecycleMode_SANDBOX_LIFECYCLE_MODE_PER_RUN,
		},
	})
	if err != nil {
		t.Fatalf("expected idle PER_SESSION eviction to allow new run, got: %v", err)
	}
	if err := p.Cleanup(t.Context(), "conc-sess-replacement", ws3); err != nil {
		t.Fatalf("Cleanup replacement: %v", err)
	}
	if err := p.Cleanup(t.Context(), succeeded[1].sess, succeeded[1].ws); err != nil {
		t.Fatalf("Cleanup second active: %v", err)
	}
	if err := p.CloseSandboxes(t.Context()); err != nil {
		t.Fatalf("CloseSandboxes: %v", err)
	}
	if active, _, _ := p.SandboxMetrics(t.Context()); active != 0 {
		t.Fatalf("expected 0 tracked containers after cleanup+close, got %d", active)
	}
}
