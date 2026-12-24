package core_test

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/events"
	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/store/sqlite"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

type fakeSandboxExecutor struct {
	staging spi.SandboxStagingPaths
}

func (f *fakeSandboxExecutor) Workdir() string { return "/workspace" }

func (f *fakeSandboxExecutor) ResolveStaging(kind spi.SandboxStagingKind) (string, string, error) {
	switch kind {
	case spi.SandboxStagingConfig:
		return f.staging.ConfigDir, "/run/agentd/cfg", nil
	case spi.SandboxStagingSkills:
		return f.staging.SkillsDir, "/run/agentd/skills", nil
	case spi.SandboxStagingSession:
		return f.staging.SessionDir, "/run/agentd/session", nil
	case spi.SandboxStagingTmp:
		return f.staging.TmpDir, "/run/agentd/tmp", nil
	default:
		return "", "", errors.New("unknown staging kind")
	}
}

func (f *fakeSandboxExecutor) StartProcess(context.Context, spi.SandboxProcessSpec) (spi.ManagedProcess, error) {
	return nil, errors.New("not implemented in fake")
}

type fakeSandboxProvider struct {
	mu           sync.Mutex
	defaultImage string
	lastStaging  spi.SandboxStagingPaths
	skillsAtPrep bool
	cleaned      []string
	reaped       int
	reclaimed    int
	provisionReq spi.SandboxProvisionRequest
	probes       []spi.SandboxRuntimeProbe
}

func (*fakeSandboxProvider) Name() string        { return "fake-sandbox" }
func (*fakeSandboxProvider) Mode() pb.WorkspaceMode { return pb.WorkspaceMode_WORKSPACE_MODE_DOCKER }

func (p *fakeSandboxProvider) Prepare(ctx context.Context, sessionID string, spec *pb.WorkspaceSpec) (spi.PreparedWorkspace, error) {
	staging, ok := spi.SandboxStagingFromContext(ctx)
	if !ok {
		return spi.PreparedWorkspace{}, errors.New("missing sandbox staging in context")
	}
	p.mu.Lock()
	p.lastStaging = staging
	if entries, err := os.ReadDir(staging.SkillsDir); err == nil && len(entries) > 0 {
		p.skillsAtPrep = true
	}
	p.mu.Unlock()
	dir := filepath.Join(filepath.Dir(staging.ConfigDir), "ws")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return spi.PreparedWorkspace{}, err
	}
	return spi.PreparedWorkspace{
		Driver:           p.Name(),
		Path:             dir,
		ContainerID:      "cid-" + staging.RunID,
		ContainerWorkdir: "/workspace",
		Sandbox:          &fakeSandboxExecutor{staging: staging},
	}, nil
}

func (p *fakeSandboxProvider) Cleanup(_ context.Context, _ string, prepared spi.PreparedWorkspace) error {
	p.mu.Lock()
	p.cleaned = append(p.cleaned, prepared.ContainerID)
	p.mu.Unlock()
	return nil
}

func (p *fakeSandboxProvider) Provision(_ context.Context, req spi.SandboxProvisionRequest) (spi.SandboxProvisionResult, error) {
	p.mu.Lock()
	p.provisionReq = req
	p.mu.Unlock()
	count := max(req.Count, 1)
	return spi.SandboxProvisionResult{Accepted: true, PreparedCount: count, Message: "provisioned"}, nil
}

func (p *fakeSandboxProvider) ReapOrphans(_ context.Context, active map[string]struct{}) (int, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.reaped++
	return len(active) + 1, nil
}

func (p *fakeSandboxProvider) SandboxMetrics(context.Context) (int, int, []string) {
	return 2, 16, []string{"runc", "runsc"}
}

func (p *fakeSandboxProvider) ProbeImageRuntimes(_ context.Context, _ string, _ []string) ([]spi.SandboxRuntimeProbe, error) {
	return p.probes, nil
}

func (p *fakeSandboxProvider) DefaultSandboxImage() string { return p.defaultImage }
func (p *fakeSandboxProvider) CloseSandboxes(context.Context) error {
	return nil
}
func (p *fakeSandboxProvider) ReclaimIdle(context.Context, time.Time) (int, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.reclaimed++
	return 1, nil
}

type sandboxTestDriver struct {
	id              string
	supportsSandbox bool
	installedHost   bool
	mu              sync.Mutex
	seenReqs        []spi.OpenRequest
}

func (d *sandboxTestDriver) ID() string                  { return d.id }
func (d *sandboxTestDriver) Family() pb.ProtocolFamily   { return pb.ProtocolFamily_PROTOCOL_FAMILY_ACP }
func (d *sandboxTestDriver) Source() string              { return "builtin" }
func (d *sandboxTestDriver) SupportsSandboxExecution() bool { return d.supportsSandbox }

func (d *sandboxTestDriver) Probe(_ context.Context, _ pb.ProbeLevel) (*pb.RuntimeDescriptor, error) {
	return &pb.RuntimeDescriptor{
		RuntimeId: d.id, DisplayName: d.id, ProtocolFamily: d.Family(), Source: d.Source(),
		Installed: d.installedHost, AuthState: pb.RuntimeAuthState_RUNTIME_AUTH_STATE_NOT_PROBED,
	}, nil
}

func (d *sandboxTestDriver) OpenSession(_ context.Context, req spi.OpenRequest) (spi.RuntimeSession, error) {
	d.mu.Lock()
	d.seenReqs = append(d.seenReqs, req)
	d.mu.Unlock()
	ch := make(chan *pb.RecordEnvelope, 2)
	ch <- &pb.RecordEnvelope{
		StreamId: "s-" + req.Spec.GetRunId(), Seq: 1,
		Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
			Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL, RunState: pb.RunState_RUN_STATE_SUCCEEDED,
		}},
	}
	close(ch)
	return &minimalTestSession{streamID: "s-" + req.Spec.GetRunId(), events: ch}, nil
}

type minimalTestSession struct {
	streamID string
	events   chan *pb.RecordEnvelope
}

func (s *minimalTestSession) StreamID() string                              { return s.streamID }
func (s *minimalTestSession) NativeSessionHandle() string                   { return "native-1" }
func (s *minimalTestSession) EffectiveCapabilities() *pb.RuntimeCapabilities { return &pb.RuntimeCapabilities{} }
func (s *minimalTestSession) Events() <-chan *pb.RecordEnvelope             { return s.events }
func (s *minimalTestSession) Deliver(context.Context, string, *pb.ActorRef, *pb.DeliverInputCommand) (*pb.CommandResult, error) {
	return &pb.CommandResult{Accepted: true}, nil
}
func (s *minimalTestSession) Abort(context.Context, string) error                          { return nil }
func (s *minimalTestSession) Withdraw(context.Context, string) error                       { return nil }
func (s *minimalTestSession) AnswerInteraction(context.Context, *pb.AnswerInteractionCommand) error {
	return nil
}
func (s *minimalTestSession) Close(context.Context, bool) pb.CleanupState {
	return pb.CleanupState_CLEANUP_STATE_CONFIRMED
}

var _ io.Closer = (*sqlite.Store)(nil)

func TestKernelSandboxIsolationPolicyStagingAndProvisioning(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	st, err := sqlite.Open(ctx, filepath.Join(root, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	adapted := &sandboxTestDriver{id: "adapted", supportsSandbox: true, installedHost: false}
	hostOnly := &sandboxTestDriver{id: "hostonly", supportsSandbox: false, installedHost: true}
	runtimes := spi.NewRuntimeRegistry()
	runtimes.MustRegister(adapted)
	runtimes.MustRegister(hostOnly)

	prov := &fakeSandboxProvider{
		defaultImage: "registry.internal/agentd:v1",
		probes: []spi.SandboxRuntimeProbe{{
			RuntimeID: "adapted", Installed: true, Version: "2.0.0", Executable: "/usr/local/bin/adapted", ImageDigest: "sha256:abc",
		}},
	}
	workspaces := spi.NewWorkspaceRegistry(pb.WorkspaceMode_WORKSPACE_MODE_DOCKER)
	workspaces.MustRegister(prov)

	k := core.NewKernel(runtimes, workspaces, st, events.NewBus()).WithStorage(core.StorageConfig{
		ScratchDir:         filepath.Join(root, "tmp"),
		SessionStoreDir:    filepath.Join(root, "sessions"),
		SandboxSessionsDir: filepath.Join(root, "sandbox-sessions"),
	})
	defer func() { _ = k.Shutdown(context.Background()) }()

	// 1. Fail-closed for unadapted runtime requesting container sandbox.
	_, err = k.StartRun(ctx, &pb.RunSpec{
		RunId: "r-reject", RuntimeId: "hostonly",
		Workspace: &pb.WorkspaceSpec{Mode: pb.WorkspaceMode_WORKSPACE_MODE_DOCKER, ContainerImage: "registry.internal/agentd:v1"},
	}, 0)
	if err == nil || !strings.Contains(err.Error(), "does not support container sandbox") {
		t.Fatalf("expected fail-closed sandbox rejection for hostonly runtime, got %v", err)
	}

	// 2. Adapted runtime receives pre-projected skills + scoped session dir before container prepare.
	_, err = k.StartRun(ctx, &pb.RunSpec{
		RunId: "r-u1", SessionId: "sess-1", RuntimeId: "adapted",
		Skills: []*pb.SkillSpec{{Name: "report", Content: "Write report"}},
		Workspace: &pb.WorkspaceSpec{
			Mode:           pb.WorkspaceMode_WORKSPACE_MODE_DOCKER,
			ContainerImage: "registry.internal/agentd:v1",
			Sandbox:        &pb.ContainerSandboxSpec{SandboxScopeId: "user:u01"},
		},
	}, 0)
	if err != nil {
		t.Fatalf("StartRun r-u1: %v", err)
	}
	_, err = k.StartRun(ctx, &pb.RunSpec{
		RunId: "r-u2", SessionId: "sess-2", RuntimeId: "adapted",
		Workspace: &pb.WorkspaceSpec{
			Mode:           pb.WorkspaceMode_WORKSPACE_MODE_DOCKER,
			ContainerImage: "registry.internal/agentd:v1",
			Sandbox:        &pb.ContainerSandboxSpec{SandboxScopeId: "user:u02"},
		},
	}, 0)
	if err != nil {
		t.Fatalf("StartRun r-u2: %v", err)
	}
	if !prov.skillsAtPrep {
		t.Fatal("expected skills to be materialized inside sandbox staging before container Prepare")
	}
	if len(adapted.seenReqs) != 2 {
		t.Fatalf("expected 2 seen OpenRequests, got %d", len(adapted.seenReqs))
	}
	if adapted.seenReqs[0].Sandbox == nil || adapted.seenReqs[0].SessionStoreDir == adapted.seenReqs[1].SessionStoreDir {
		t.Fatalf("expected distinct isolated SessionStoreDir per sandbox_scope_id: %q vs %q",
			adapted.seenReqs[0].SessionStoreDir, adapted.seenReqs[1].SessionStoreDir)
	}
	if strings.HasPrefix(adapted.seenReqs[0].SessionStoreDir, filepath.Join(root, "sessions")) {
		t.Fatalf("sandbox run must not mount global profile SessionStoreDir: %q", adapted.seenReqs[0].SessionStoreDir)
	}

	// 3. NodeResources & image runtime enrichment.
	res := k.NodeResources(ctx)
	if res.GetCpuCount() <= 0 || res.GetActiveSandboxContainers() != 2 || res.GetMaxSandboxContainers() != 16 ||
		!slices.Contains(res.GetSupportedContainerRuntimes(), "runsc") {
		t.Fatalf("unexpected NodeResources: %+v", res)
	}
	probed, err := k.ProbeRuntimesWithSandboxes(ctx, pb.ProbeLevel_PROBE_LEVEL_LOCAL, nil)
	if err != nil {
		t.Fatal(err)
	}
	var foundAdapted bool
	for _, desc := range probed {
		if desc.GetRuntimeId() == "adapted" {
			foundAdapted = true
			if !desc.GetInstalled() || !slices.Contains(desc.GetExecutionTargets(), "container") || desc.GetSandboxImageDigest() != "sha256:abc" {
				t.Fatalf("expected adapted runtime enriched from sandbox image, got %+v", desc)
			}
		}
	}
	if !foundAdapted {
		t.Fatal("missing adapted runtime in probe output")
	}

	// 4. Active provisioning via PrepareRuntimeSpec and control-plane PrepareRuntimeCommand.
	cmdRes, err := k.ExecuteCommand(ctx, &pb.CommandEnvelope{
		CommandId: "cmd-prep-1",
		Command: &pb.CommandEnvelope_PrepareRuntime{PrepareRuntime: &pb.PrepareRuntimeCommand{
			RuntimeId: "adapted", ContainerImage: "registry.internal/agentd:v1",
			ContainerRuntime: "runsc", Count: 2, TtlSeconds: 120, PullIfMissing: true,
		}},
	})
	if err != nil || !cmdRes.GetAccepted() {
		t.Fatalf("PrepareRuntimeCommand = (%+v, %v)", cmdRes, err)
	}
	if prov.provisionReq.Count != 2 || prov.provisionReq.ContainerRuntime != "runsc" || !prov.provisionReq.PullIfMissing {
		t.Fatalf("unexpected forwarded provision request: %+v", prov.provisionReq)
	}

	// 5. Orphan reconciliation & idle reclamation hooks.
	if n, err := k.ReconcileSandboxes(ctx); err != nil || n == 0 {
		t.Fatalf("ReconcileSandboxes = (%d, %v)", n, err)
	}
	if n, err := k.ReclaimIdleSandboxes(ctx); err != nil || n != 1 {
		t.Fatalf("ReclaimIdleSandboxes = (%d, %v)", n, err)
	}
}
