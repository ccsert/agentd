package core_test

import (
	"context"
	"errors"
	"maps"
	"path/filepath"
	"testing"

	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
)

type sessionListDriver struct {
	spi.RuntimeDriver
	page func(string, int, string) ([]*pb.RuntimeSessionInfo, string, error)
}

func (d sessionListDriver) ListSessions(_ context.Context, workdir string, limit int, cursor string) ([]*pb.RuntimeSessionInfo, string, error) {
	return d.page(workdir, limit, cursor)
}

func TestListRuntimeSessions(t *testing.T) {
	ctx := t.Context()
	runtimes := spi.NewRuntimeRegistry()
	runtimes.MustRegister(&fakeDriver{})
	k := core.NewKernel(runtimes, nil, nil, nil)

	if _, err := k.ListRuntimeSessions(ctx, nil); !errors.Is(err, core.ErrInvalidSessionRequest) {
		t.Fatalf("missing runtime: %v", err)
	}
	if _, err := k.ListRuntimeSessions(ctx, &pb.ListRuntimeSessionsRequest{RuntimeId: "unknown"}); !errors.Is(err, core.ErrRuntimeNotRegistered) {
		t.Fatalf("unknown runtime: %v", err)
	}
	if _, err := k.ListRuntimeSessions(ctx, &pb.ListRuntimeSessionsRequest{RuntimeId: "fake"}); err == nil {
		t.Fatal("expected unsupported listing")
	} else {
		requireUnsupportedSessionOption(t, err)
	}

	runtimes = spi.NewRuntimeRegistry()
	k = core.NewKernel(runtimes, nil, nil, nil)
	workdir := t.TempDir()
	first := &pb.RuntimeSessionInfo{NativeSessionHandle: "one", Title: "first session", Workdir: workdir}
	second := &pb.RuntimeSessionInfo{RuntimeId: "fake", NativeSessionHandle: "two", Metadata: map[string]string{"key": "value"}}
	driverErr := errors.New("session index unavailable")
	runtimes.MustRegister(sessionListDriver{
		RuntimeDriver: &fakeDriver{},
		page: func(path string, limit int, cursor string) ([]*pb.RuntimeSessionInfo, string, error) {
			if path != workdir {
				t.Fatalf("workdir = %q, want %q", path, workdir)
			}
			switch cursor {
			case "":
				if limit != 50 {
					t.Fatalf("default limit = %d, want 50", limit)
				}
				return []*pb.RuntimeSessionInfo{first, nil}, "opaque+next=", nil
			case "opaque+next=":
				if limit != 256 {
					t.Fatalf("maximum limit = %d, want 256", limit)
				}
				return []*pb.RuntimeSessionInfo{second}, "", nil
			default:
				if limit != 7 {
					t.Fatalf("explicit limit = %d, want 7", limit)
				}
				return nil, "", driverErr
			}
		},
	})
	req := &pb.ListRuntimeSessionsRequest{RuntimeId: "fake", Workdir: workdir}
	page, err := k.ListRuntimeSessions(ctx, req)
	if err != nil || len(page.GetSessions()) != 1 || page.GetNextCursor() != "opaque+next=" {
		t.Fatalf("first page: %v, %v", page, err)
	}
	want := proto.CloneOf(first)
	want.RuntimeId = "fake"
	if !proto.Equal(page.GetSessions()[0], want) || first.GetRuntimeId() != "" {
		t.Fatalf("runtime ID normalization: reply=%v driver=%v", page.GetSessions()[0], first)
	}
	req.Cursor, req.Limit = page.GetNextCursor(), 1000
	page, err = k.ListRuntimeSessions(ctx, req)
	if err != nil || len(page.GetSessions()) != 1 || page.GetNextCursor() != "" || !proto.Equal(page.GetSessions()[0], second) {
		t.Fatalf("second page: %v, %v", page, err)
	}
	req.Cursor, req.Limit = "driver-error", 7
	if _, err := k.ListRuntimeSessions(ctx, req); !errors.Is(err, driverErr) {
		t.Fatalf("driver error: %v", err)
	}
}

type forkTestDriver struct {
	hybridDriver
	supportsFork        bool
	supportsForkAccount bool
	supportsAnchor      bool
	refuseFork          bool
	probeLevels         []pb.ProbeLevel
}

func (d *forkTestDriver) Probe(_ context.Context, level pb.ProbeLevel) (*pb.RuntimeDescriptor, error) {
	d.probeLevels = append(d.probeLevels, level)
	caps := &pb.RuntimeCapabilities{
		SupportsForkAnchor: d.supportsAnchor,
		SupportsFork: (d.supportsFork && level == pb.ProbeLevel_PROBE_LEVEL_LOCAL) ||
			(d.supportsForkAccount && level == pb.ProbeLevel_PROBE_LEVEL_ACCOUNT),
	}
	if d.refuseFork {
		caps.RefusedOptions = map[string]string{"fork_session": "unsupported"}
	}
	return &pb.RuntimeDescriptor{RuntimeId: d.ID(), Installed: true, Capabilities: caps}, nil
}

func TestForkRunInheritsSourceAndAppliesOverrides(t *testing.T) {
	ctx := t.Context()
	driver := &forkTestDriver{supportsFork: true}
	var opened []*pb.RunSpec
	driver.open = func(req spi.OpenRequest, _ *hybridSession) {
		opened = append(opened, proto.CloneOf(req.Spec))
	}
	store := openRecoveryStore(t, filepath.Join(t.TempDir(), "fork.db"))
	k := newHybridKernel(t, store, nil, driver)
	source, err := k.StartRun(ctx, &pb.RunSpec{
		RuntimeId: "fake", Model: "source-model",
		Workspace:      &pb.WorkspaceSpec{Mode: dir, LocalPath: "/original/path", EnvVars: map[string]string{"ONLY_SOURCE": "source"}},
		CorrelationRef: map[string]string{"keep": "link", "replace": "old"},
		Metadata:       map[string]string{"keep": "label", "replace": "old"},
	}, 0)
	if err != nil {
		t.Fatal(err)
	}
	const secret = "private-fork-credential"
	if err := k.ApplyCapabilityBundle(ctx, &pb.CapabilityBundle{
		InstructionLayers: []*pb.InstructionLayer{{Content: "bundle instructions"}},
		EnvDefaults:       map[string]string{"FOR_FORK": "configured"},
	}); err != nil {
		t.Fatal(err)
	}

	override := &pb.RunSpec{
		SessionId: source.GetSessionId(), NativeSessionHandle: "ignored",
		CorrelationRef: map[string]string{"replace": "new"},
		Metadata:       map[string]string{"replace": "new", "sensitive": secret},
		RunCredentials: map[string]string{"token": secret},
	}
	snapshot := proto.CloneOf(override)
	fork, err := k.ForkRun(ctx, source.GetRunId(), override)
	if err != nil {
		t.Fatal(err)
	}
	if fork.GetRunId() == "" || fork.GetRunId() == source.GetRunId() ||
		fork.GetSessionId() == "" || fork.GetSessionId() == source.GetSessionId() ||
		fork.GetStreamId() == "" || fork.GetStreamId() == source.GetStreamId() ||
		fork.GetState() != running || fork.GetSourceNativeSessionHandle() != "native-start" {
		t.Fatalf("fork identity: source=%v, fork=%v", source, fork)
	}
	spec := opened[1]
	if spec.GetRuntimeId() != "fake" || spec.GetModel() != "source-model" ||
		spec.GetNativeSessionHandle() != "native-start" || !spec.GetForkSession() ||
		spec.GetRunId() != fork.GetRunId() || spec.GetSessionId() != fork.GetSessionId() ||
		spec.GetSystemInstructions() != "bundle instructions" {
		t.Fatalf("fork did not inherit source and pass through startup: %v", spec)
	}
	record, err := store.GetRun(ctx, source.GetRunId())
	if err != nil {
		t.Fatal(err)
	}
	workspace := &pb.WorkspaceSpec{Mode: dir, LocalPath: record.Workdir, EnvVars: map[string]string{"FOR_FORK": "configured"}}
	if !proto.Equal(spec.GetWorkspace(), workspace) {
		t.Fatalf("inherited workspace = %v, want %v", spec.GetWorkspace(), workspace)
	}
	got, err := k.GetRunSummary(ctx, fork.GetRunId())
	if err != nil {
		t.Fatal(err)
	}
	if !maps.Equal(got.GetCorrelationRef(), map[string]string{"keep": "link", "replace": "new"}) ||
		got.GetMetadata()["keep"] != "label" || got.GetMetadata()["replace"] != "new" ||
		got.GetMetadata()["forked_from_run_id"] != source.GetRunId() || got.GetMetadata()["sensitive"] == secret {
		t.Fatal("fork labels were not merged and redacted")
	}
	original, err := k.GetRunSummary(ctx, source.GetRunId())
	if err != nil || original.GetMetadata()["replace"] != "old" || original.GetMetadata()["forked_from_run_id"] != "" ||
		!proto.Equal(override, snapshot) {
		t.Fatal("fork mutated its source or override")
	}

	custom := &pb.RunSpec{RunId: "custom-run", SessionId: "custom-session", Model: "custom-model",
		Metadata:  map[string]string{"forked_from_run_id": "caller-label"},
		Workspace: &pb.WorkspaceSpec{Mode: dir, LocalPath: "/explicit/path"},
	}
	explicit, err := k.ForkRun(ctx, source.GetRunId(), custom)
	if err != nil || explicit.GetRunId() != custom.GetRunId() || explicit.GetSessionId() != custom.GetSessionId() {
		t.Fatalf("explicit fork IDs: %v, %v", explicit, err)
	}
	if got := opened[2]; got.GetModel() != custom.GetModel() || got.GetWorkspace().GetLocalPath() != "/explicit/path" ||
		got.GetMetadata()["forked_from_run_id"] != "caller-label" {
		t.Fatalf("fork did not keep explicit overrides: %v", got)
	}
	if _, err := k.ForkRun(ctx, source.GetRunId(), custom); !errors.Is(err, core.ErrForkRunIDInUse) || len(opened) != 3 {
		t.Fatalf("duplicate fork run ID was not rejected: %v", err)
	}
	child, err := k.ForkRun(ctx, fork.GetRunId(), &pb.RunSpec{Metadata: map[string]string{"parent_run_id": "caller"}})
	if err != nil {
		t.Fatal(err)
	}
	descendant, err := k.GetRunSummary(ctx, child.GetRunId())
	if err != nil || descendant.GetMetadata()["parent_run_id"] != fork.GetRunId() || descendant.GetMetadata()["forked_from_run_id"] != source.GetRunId() {
		t.Fatalf("incorrect lineage: %v, %v", descendant.GetMetadata(), err)
	}

}

func TestForkRunInheritsWorktreeAnchors(t *testing.T) {
	ctx := t.Context()
	driver := &forkTestDriver{supportsFork: true}
	var forkWorkspace *pb.WorkspaceSpec
	driver.open = func(req spi.OpenRequest, _ *hybridSession) {
		if req.Spec.GetForkSession() {
			forkWorkspace = proto.CloneOf(req.Spec.GetWorkspace())
		}
	}
	store := openRecoveryStore(t, filepath.Join(t.TempDir(), "fork.db"))
	k := newHybridKernel(t, store, nil, driver)
	const git = pb.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE
	k.Workspaces().MustRegister(hybridWorkspace{mode: git})
	for _, tc := range []struct {
		name string
		spec *pb.WorkspaceSpec
		want *pb.WorkspaceSpec
	}{
		{"remote", &pb.WorkspaceSpec{Mode: git, RepoUrl: "https://user:password@host.example/repo?token=private", BaseRef: "main", CheckoutBranch: "source-branch"},
			&pb.WorkspaceSpec{Mode: git, RepoUrl: "https://host.example/repo", BaseRef: "main"}},
		{"local", &pb.WorkspaceSpec{Mode: git, LocalPath: "/source/repo"},
			&pb.WorkspaceSpec{Mode: git, BaseRef: "HEAD"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source, err := k.StartRun(ctx, &pb.RunSpec{RuntimeId: "fake", Workspace: tc.spec}, 0)
			if err != nil {
				t.Fatal(err)
			}
			if tc.name == "local" {
				rec, err := store.GetRun(ctx, source.GetRunId())
				if err != nil || rec.Workdir == "" {
					t.Fatalf("resolved source worktree: %q, %v", rec.Workdir, err)
				}
				tc.want.LocalPath = rec.Workdir
			}
			if _, err := k.ForkRun(ctx, source.GetRunId(), nil); err != nil {
				t.Fatal(err)
			}
			if !proto.Equal(forkWorkspace, tc.want) {
				t.Fatalf("fork worktree = %v, want %v", forkWorkspace, tc.want)
			}
		})
	}
}

func TestForkRunRejectsInvalidRequestsAndAppliesPolicy(t *testing.T) {
	ctx := t.Context()
	driver := &forkTestDriver{}
	var opens int
	driver.open = func(spi.OpenRequest, *hybridSession) { opens++ }
	store := openRecoveryStore(t, filepath.Join(t.TempDir(), "fork.db"))
	k := newHybridKernel(t, store, nil, driver)
	source, err := k.StartRun(ctx, &pb.RunSpec{RuntimeId: "fake", Model: "source-model"}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertRun(ctx, spi.RunRecord{RunID: "no-handle", RuntimeID: "fake"}); err != nil {
		t.Fatal(err)
	}
	unsupported := pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION
	rejected := pb.FailureCode_FAILURE_CODE_POLICY_REJECTED
	for _, tc := range []struct {
		name, id string
		spec     *pb.RunSpec
		failure  pb.FailureCode
		err      error
	}{
		{name: "empty source", id: " ", err: core.ErrInvalidSessionRequest},
		{name: "unknown source", id: "unknown", err: spi.ErrRunNotFound},
		{name: "missing handle", id: "no-handle", failure: unsupported},
		{name: "same run ID", id: source.GetRunId(), spec: &pb.RunSpec{RunId: source.GetRunId()}, err: core.ErrInvalidSessionRequest},
		{name: "different runtime", id: source.GetRunId(), spec: &pb.RunSpec{RuntimeId: "other"}, failure: unsupported},
		{name: "unsupported runtime", id: source.GetRunId(), failure: unsupported},
		{name: "denied inherited model", id: source.GetRunId(), failure: rejected},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.failure == rejected {
				driver.supportsFork = true
				if err := k.ApplyCapabilityBundle(ctx, &pb.CapabilityBundle{
					Policy: &pb.PolicyGuardrails{AllowedModels: []string{"allowed-model"}},
				}); err != nil {
					t.Fatal(err)
				}
			}
			_, err := k.ForkRun(ctx, tc.id, tc.spec)
			switch {
			case tc.err != nil:
				if !errors.Is(err, tc.err) {
					t.Fatalf("fork error = %v, want %v", err, tc.err)
				}
			case tc.failure == unsupported:
				requireUnsupportedSessionOption(t, err)
			case tc.failure == rejected:
				requirePolicyRejected(t, err)
			}
			if opens != 1 {
				t.Fatalf("rejected fork opened a runtime, calls = %d", opens)
			}
		})
	}
}

func TestForkRunEscalatesCapabilityProbeToAccount(t *testing.T) {
	ctx := t.Context()
	driver := &forkTestDriver{supportsForkAccount: true}
	var opens int
	driver.open = func(spi.OpenRequest, *hybridSession) { opens++ }
	store := openRecoveryStore(t, filepath.Join(t.TempDir(), "fork-account.db"))
	k := newHybridKernel(t, store, nil, driver)
	source, err := k.StartRun(ctx, &pb.RunSpec{RuntimeId: "fake"}, 0)
	if err != nil {
		t.Fatal(err)
	}
	driver.probeLevels = nil
	fork, err := k.ForkRun(ctx, source.GetRunId(), nil)
	if err != nil {
		t.Fatalf("expected handshake-discovered fork to succeed, got %v", err)
	}
	if fork.GetRunId() == "" || opens != 2 {
		t.Fatalf("fork = %v, opens = %d", fork, opens)
	}
	wantLevels := []pb.ProbeLevel{pb.ProbeLevel_PROBE_LEVEL_LOCAL, pb.ProbeLevel_PROBE_LEVEL_ACCOUNT}
	if len(driver.probeLevels) != 2 || driver.probeLevels[0] != wantLevels[0] || driver.probeLevels[1] != wantLevels[1] {
		t.Fatalf("probe levels = %v, want %v", driver.probeLevels, wantLevels)
	}

	driver.supportsForkAccount = false
	driver.refuseFork = true
	driver.probeLevels = nil
	if _, err := k.ForkRun(ctx, source.GetRunId(), nil); err == nil {
		t.Fatal("expected refused fork option to fail")
	} else {
		requireUnsupportedSessionOption(t, err)
	}
	if len(driver.probeLevels) != 1 || driver.probeLevels[0] != pb.ProbeLevel_PROBE_LEVEL_LOCAL {
		t.Fatalf("refused fork should skip ACCOUNT probe, got %v", driver.probeLevels)
	}
}

func requireUnsupportedSessionOption(t *testing.T, err error) {
	t.Helper()
	var policy *core.PolicyError
	if !errors.As(err, &policy) || policy.Code != pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION {
		t.Fatalf("expected unsupported option, got %v", err)
	}
}

func TestForkRunIdempotencyReplaysOriginalRun(t *testing.T) {
	ctx := t.Context()
	driver := &forkTestDriver{supportsFork: true}
	store := openRecoveryStore(t, filepath.Join(t.TempDir(), "fork-retry.db"))
	kernel := newHybridKernel(t, store, nil, driver)
	source, err := kernel.StartRun(ctx, &pb.RunSpec{RuntimeId: driver.ID()}, 0)
	if err != nil {
		t.Fatal(err)
	}
	override := &pb.RunSpec{RunId: "forked", Prompt: "fork prompt"}
	fork, err := kernel.ForkRun(ctx, source.GetRunId(), override, "fork-key")
	if err != nil {
		t.Fatal(err)
	}
	replay, err := kernel.ForkRun(ctx, source.GetRunId(), override, "fork-key")
	if err != nil || !proto.Equal(fork, replay) {
		t.Fatalf("fork replay: %v / %v", replay, err)
	}
	override.Prompt = "different"
	if _, err := kernel.ForkRun(ctx, source.GetRunId(), override, "fork-key"); !errors.Is(err, core.ErrIdempotencyConflict) {
		t.Fatalf("fork key conflict: %v", err)
	}
}

func TestForkAnchorMustBelongToCompletedRootTurn(t *testing.T) {
	ctx := t.Context()
	db := filepath.Join(t.TempDir(), "anchors.db")
	st := openRecoveryStore(t, db)
	const turnEnded = pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED
	const okState = pb.RunState_RUN_STATE_SUCCEEDED
	event := func(id string, state pb.RunState, path ...string) *pb.RecordEnvelope {
		r := recoveryControl(turnEnded, nil)
		r.GetControlEvent().RunState = state
		r.GetControlEvent().ForkAnchor = id
		r.AgentPath = path
		return r
	}
	records := []*pb.RecordEnvelope{event("child", okState, "subagent"), event("failed", failed)}
	for range 130 {
		records = append(records, semantic(text, "history"))
	}
	records = append(records, event("first", okState), event("last", okState))
	rec := stageInterrupted(t, st, "source", 0, records...)
	rec.NativeSessionHandle = "original"
	if err := st.UpsertRun(ctx, rec); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	st = openRecoveryStore(t, db)
	driver := &forkTestDriver{supportsFork: true}
	var opened []*pb.RunSpec
	driver.open = func(req spi.OpenRequest, _ *hybridSession) { opened = append(opened, proto.CloneOf(req.Spec)) }
	k := newHybridKernel(t, st, nil, driver)
	for _, bad := range []string{"missing", "child", "failed"} {
		if _, err := k.ForkRun(ctx, "source", &pb.RunSpec{ForkAnchor: bad}); !errors.Is(err, core.ErrInvalidSessionRequest) {
			t.Fatalf("accepted %q: %v", bad, err)
		}
	}
	_, err := k.StartRun(ctx, &pb.RunSpec{RuntimeId: driver.ID(), NativeSessionHandle: "original", ForkAnchor: "first"}, 0)
	requireUnsupportedSessionOption(t, err)
	_, err = k.ForkRun(ctx, "source", &pb.RunSpec{ForkAnchor: "first"})
	requireUnsupportedSessionOption(t, err)
	if len(opened) != 0 {
		t.Fatalf("invalid requests opened %d runtimes", len(opened))
	}
	driver.supportsAnchor = true
	override := &pb.RunSpec{ForkAnchor: "first"}
	fork, err := k.ForkRun(ctx, "source", override, "first-fork")
	if err != nil {
		t.Fatal(err)
	}
	replay, err := k.ForkRun(ctx, "source", override, "first-fork")
	if err != nil || !proto.Equal(fork, replay) || len(opened) != 1 {
		t.Fatalf("anchored retry %v, %v (%d opens)", replay, err, len(opened))
	}
	if spec := opened[0]; spec.GetForkAnchor() != "first" || !spec.GetForkSession() || spec.GetNativeSessionHandle() != "original" {
		t.Fatal("lost fork selection")
	}
	override.ForkAnchor = "last"
	if _, err := k.ForkRun(ctx, "source", override, "first-fork"); !errors.Is(err, core.ErrIdempotencyConflict) {
		t.Fatalf("changed anchor reused key: %v", err)
	}
}
