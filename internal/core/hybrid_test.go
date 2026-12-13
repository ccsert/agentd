package core_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/events"
	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/store/sqlite"
	"agentd.dev/agentd/internal/workspaces/ephemeral"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
)

const (
	local   = pb.RunOrigin_RUN_ORIGIN_LOCAL
	remote  = pb.RunOrigin_RUN_ORIGIN_CONTROL_PLANE
	only    = pb.CollaborationMode_COLLABORATION_MODE_LOCAL_ONLY
	shared  = pb.CollaborationMode_COLLABORATION_MODE_SHARED
	off     = pb.LocalSyncMode_LOCAL_SYNC_MODE_OFF
	usage   = pb.LocalSyncMode_LOCAL_SYNC_MODE_METADATA_USAGE
	full    = pb.LocalSyncMode_LOCAL_SYNC_MODE_FULL_REDACTED
	running = pb.RunState_RUN_STATE_RUNNING
	failed  = pb.RunState_RUN_STATE_FAILED
	dir     = pb.WorkspaceMode_WORKSPACE_MODE_LOCAL_DIR
	docker  = pb.WorkspaceMode_WORKSPACE_MODE_DOCKER
	input   = pb.SemanticEventKind_SEMANTIC_EVENT_KIND_USER_INPUT
	text    = pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA
	resolve = pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_RESOLVED
)

type hybridDriver struct {
	fakeDriver
	open func(spi.OpenRequest, *hybridSession)
	mode string
}

func (d *hybridDriver) OpenSession(_ context.Context, req spi.OpenRequest) (spi.RuntimeSession, error) {
	s := &hybridSession{
		fakeSession: &fakeSession{events: make(chan *pb.RecordEnvelope, 32), deliverCalls: &d.deliverCalls},
		id:          req.Spec.GetRunId(), mode: d.mode,
	}
	if d.open != nil {
		d.open(req, s)
	}
	return s, nil
}

type hybridSession struct {
	*fakeSession
	id   string
	mode string
}

func (s *hybridSession) StreamID() string { return s.id + "-stream" }

func (s *hybridSession) NativeSessionHandle() string {
	if s.closed.Load() {
		return "native-final"
	}
	return "native-start"
}

func (s *hybridSession) Deliver(ctx context.Context, commandID string, actor *pb.ActorRef, cmd *pb.DeliverInputCommand) (*pb.CommandResult, error) {
	if cmd.GetInputId() == "rejected" {
		return &pb.CommandResult{Accepted: false}, nil
	}
	if s.mode == "echo" && cmd.GetInputId() != "last" {
		event := semantic(input, cmd.GetContent())
		event.GetSemanticEvent().Sender = actor
		s.events <- event
	}
	return s.fakeSession.Deliver(ctx, commandID, actor, cmd)
}

func (s *hybridSession) AnswerInteraction(ctx context.Context, answer *pb.AnswerInteractionCommand) error {
	if answer.GetRequestId() == "rejected" {
		return errors.New("interaction rejected")
	}
	if s.mode == "echo" {
		s.events <- resolution(answer.GetRequestId(), answer.GetAnswerText())
	}
	return s.fakeSession.AnswerInteraction(ctx, answer)
}

type hybridWorkspace struct{ mode pb.WorkspaceMode }

func (w hybridWorkspace) Name() string           { return w.mode.String() }
func (w hybridWorkspace) Mode() pb.WorkspaceMode { return w.mode }
func (w hybridWorkspace) Prepare(context.Context, string, *pb.WorkspaceSpec) (spi.PreparedWorkspace, error) {
	return spi.PreparedWorkspace{Path: "/private/workspace", HeadSHA: "head"}, nil
}

func newHybridKernel(t *testing.T, st spi.Store, bus spi.EventBus, driver spi.RuntimeDriver) *core.Kernel {
	t.Helper()
	rt := spi.NewRuntimeRegistry()
	rt.MustRegister(driver)
	ws := spi.NewWorkspaceRegistry(dir)
	ws.MustRegister(hybridWorkspace{mode: dir})
	ws.MustRegister(hybridWorkspace{mode: docker})
	ws.MustRegister(ephemeral.New(filepath.Join(t.TempDir(), "scratch")))
	k := core.NewKernel(rt, ws, st, bus)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := k.Shutdown(ctx); err != nil {
			t.Error(err)
		}
	})
	return k
}

func hybridFixture(t *testing.T, driver *hybridDriver, bus spi.EventBus) (*core.Kernel, *sqlite.Store) {
	t.Helper()
	st := openRecoveryStore(t, filepath.Join(t.TempDir(), "hybrid.db"))
	return newHybridKernel(t, st, bus, driver), st
}

func requirePolicyRejected(t *testing.T, err error) {
	t.Helper()
	var rejected *core.PolicyError
	if !errors.As(err, &rejected) || rejected.Code != pb.FailureCode_FAILURE_CODE_POLICY_REJECTED {
		t.Fatalf("expected policy rejection, got %v", err)
	}
}

func semantic(kind pb.SemanticEventKind, value string) *pb.RecordEnvelope {
	return &pb.RecordEnvelope{Payload: &pb.RecordEnvelope_SemanticEvent{SemanticEvent: &pb.SemanticEvent{Kind: kind, Text: value}}}
}

func resolution(id, message string) *pb.RecordEnvelope {
	return &pb.RecordEnvelope{Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
		Kind: resolve, Interaction: &pb.InteractionRequest{RequestId: id}, Message: message,
	}}}
}

func TestHybridCapabilityMergeAndSafeReadback(t *testing.T) {
	ctx := t.Context()
	const bearer = "private-managed-mcp-bearer"
	const envSecret = "private-env-default"
	const mcpEnvSecret = "private-mcp-env"
	var opened *pb.RunSpec
	driver := &hybridDriver{open: func(req spi.OpenRequest, session *hybridSession) {
		opened = req.Spec
		session.events <- semantic(text, bearer+" "+envSecret+" "+mcpEnvSecret)
	}}
	bus := events.NewBus()
	var versions []string
	bus.Subscribe(func(_ context.Context, event spi.Event) {
		if event.Kind == spi.EventCapabilityBundleUpdated {
			versions = append(versions, event.CapabilityBundleVersion)
		}
	})
	k, st := hybridFixture(t, driver, bus)
	k.SetHybridPolicy(core.HybridPolicy{Profile: "profile", LocalSyncMode: full, RemoteDispatchMode: "isolated_only", MaxRemoteConcurrentRuns: 2})
	bundle := &pb.CapabilityBundle{
		BundleVersion: "v4",
		McpServers: []*pb.McpServerSpec{
			{Name: "managed", BearerToken: bearer, Locked: true, Env: map[string]string{"MCP_TOKEN": mcpEnvSecret}},
			{Name: "overlay", Endpoint: "https://default.example"},
		},
		InstructionLayers: []*pb.InstructionLayer{
			{Id: "z", Priority: 1, Content: "second"},
			{Id: "a", Priority: 1, Content: "first"},
			{Id: "c", Priority: 5, Content: "third"},
			{Id: "empty", Priority: -1},
		},
		EnvDefaults: map[string]string{"SETTING": "default", "EXTRA": "enabled", "PASSWORD": envSecret},
		Metadata:    map[string]string{"description": bearer},
		Policy:      &pb.PolicyGuardrails{MaxLocalSyncMode: usage, AllowSharedLocalCollaboration: true},
	}
	if err := k.ApplyCapabilityBundle(ctx, bundle); err != nil {
		t.Fatal(err)
	}
	bundle.McpServers[0].BearerToken = "caller mutation"
	if k.CapabilityBundleVersion() != "v4" || !slices.Equal(versions, []string{"v4"}) {
		t.Fatalf("bundle version and events = %s, %v", k.CapabilityBundleVersion(), versions)
	}
	effective := k.GetEffectiveCapabilities()
	view := effective.GetActiveBundle()
	if effective.GetEffectiveLocalSyncMode() != usage || effective.GetRemoteDispatchMode() != "isolated_only" || effective.GetMaxRemoteConcurrentRuns() != 2 ||
		view.GetMcpServers()[0].GetBearerToken() != "" || view.GetEnvDefaults()["SETTING"] != "[REDACTED]" {
		t.Fatalf("effective capabilities = %v", effective)
	}
	for _, secret := range []string{bearer, envSecret, mcpEnvSecret} {
		if strings.Contains(view.String(), secret) {
			t.Fatalf("bundle exposed %q", secret)
		}
	}
	view.McpServers[0].Name = "readback mutation"

	spec := &pb.RunSpec{
		RuntimeId: "fake", Model: "model", LocalSyncMode: full,
		McpServers:         []*pb.McpServerSpec{{Name: "overlay", Endpoint: "https://caller.example"}},
		SystemInstructions: "caller",
		Workspace: &pb.WorkspaceSpec{
			Mode: dir, LocalPath: "/private/account-name/repo", RepoUrl: "https://user:repo-token@example.test/team/repo?token=secret",
			BaseRef: "main", CheckoutBranch: "branch", EnvVars: map[string]string{"SETTING": ""},
		},
	}
	override := proto.CloneOf(spec)
	override.McpServers[0].Name = "managed"
	_, err := k.StartRun(ctx, override, 0)
	requirePolicyRejected(t, err)
	if opened != nil {
		t.Fatal("locked override reached the runtime")
	}
	original := proto.CloneOf(spec)
	started, err := k.StartRun(ctx, spec, 0)
	if err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(spec, original) {
		t.Fatal("StartRun mutated its caller's spec")
	}
	if got := opened.GetMcpServers(); len(got) != 2 || got[0].GetBearerToken() != bearer || got[1].GetEndpoint() != "https://caller.example" {
		t.Fatalf("merged MCP servers = %v", got)
	}
	if opened.GetSystemInstructions() != "first\n\nsecond\n\nthird\n\ncaller" || opened.GetWorkspace().GetEnvVars()["SETTING"] != "" ||
		opened.GetWorkspace().GetEnvVars()["EXTRA"] != "enabled" || opened.GetWorkspace().GetEnvVars()["PASSWORD"] != envSecret {
		t.Fatalf("merged instructions and env = %v", opened)
	}
	run, err := k.GetRun(ctx, started.GetRunId())
	ws := run.GetWorkspaceSummary()
	if err != nil || run.GetOrigin() != local || run.GetCollaborationMode() != only || run.GetLocalSyncMode() != usage || run.GetModel() != "model" ||
		ws.GetMode() != dir || ws.GetRepoUrl() != "https://example.test/team/repo" || ws.GetBaseRef() != "main" ||
		ws.GetCheckoutBranch() != "branch" || ws.GetHeadSha() != "head" || ws.GetWorkspaceRef() == "" || strings.Contains(ws.String(), "private") {
		t.Fatalf("run discovery = %v, %v", run, err)
	}

	pending, err := st.ListPendingLocalRunSyncs(ctx, 10)
	if err != nil || len(pending) != 1 {
		t.Fatalf("initial sync = %v, %v", pending, err)
	}
	if err := st.MarkLocalRunSyncAcked(ctx, started.GetRunId(), pending[0].SyncRevision); err != nil {
		t.Fatal(err)
	}
	cancelled, err := k.CancelRun(ctx, started.GetRunId(), "stop", "", false)
	if err != nil || !cancelled.GetAccepted() {
		t.Fatalf("cancel = %v, %v", cancelled, err)
	}
	records, err := st.ListRecordsAfter(ctx, started.GetStreamId(), 0, 10)
	if err != nil || len(records) != 2 || !records[0].GetRedacted() ||
		records[0].GetSemanticEvent().GetText() != "[REDACTED] [REDACTED] [REDACTED]" {
		t.Fatalf("redacted WAL = %v, %v", records, err)
	}
	pending, err = st.ListPendingLocalRunSyncs(ctx, 10)
	if err != nil || len(pending) != 1 || pending[0].Run.GetState() != pb.RunState_RUN_STATE_CANCELLED ||
		pending[0].Run.GetNativeSessionHandle() != "native-final" || pending[0].FinalSummary != "[REDACTED] [REDACTED] [REDACTED]" {
		t.Fatalf("terminal sync = %v, %v", pending, err)
	}
}

func TestHybridGuardrails(t *testing.T) {
	ctx := t.Context()
	for _, tc := range []struct {
		name   string
		epoch  int64
		policy core.HybridPolicy
		guard  *pb.PolicyGuardrails
		spec   *pb.RunSpec
	}{
		{name: "denial takes precedence", guard: &pb.PolicyGuardrails{AllowedRuntimes: []string{"fake"}, DeniedRuntimes: []string{"fake"}}},
		{name: "runtime allowlist", guard: &pb.PolicyGuardrails{AllowedRuntimes: []string{"another"}}},
		{name: "model allowlist", guard: &pb.PolicyGuardrails{AllowedModels: []string{"approved"}}, spec: &pb.RunSpec{Model: "other"}},
		{name: "workspace allowlist", guard: &pb.PolicyGuardrails{AllowedWorkspaceModes: []pb.WorkspaceMode{docker}}, spec: &pb.RunSpec{Workspace: &pb.WorkspaceSpec{Mode: dir, LocalPath: "/host/source"}}},
		{name: "isolation guardrail", epoch: 1, guard: &pb.PolicyGuardrails{RequireIsolatedRemoteWorkspace: true}, spec: &pb.RunSpec{Workspace: &pb.WorkspaceSpec{Mode: dir, LocalPath: "/host/source"}}},
		{name: "duration limit", guard: &pb.PolicyGuardrails{MaxDurationSeconds: 30}, spec: &pb.RunSpec{MaxDurationSeconds: 31}},
		{name: "shared guardrail", guard: &pb.PolicyGuardrails{}, spec: &pb.RunSpec{CollaborationMode: shared}},
		{name: "sync profile ceiling", policy: core.HybridPolicy{LocalSyncMode: usage}, spec: &pb.RunSpec{LocalSyncMode: full}},
		{name: "remote disabled", epoch: 1, policy: core.HybridPolicy{RemoteDispatchMode: "disabled"}},
		{name: "isolated mode", epoch: 1, policy: core.HybridPolicy{RemoteDispatchMode: "isolated_only"}, spec: &pb.RunSpec{Workspace: &pb.WorkspaceSpec{Mode: dir, LocalPath: "/host/source"}}},
		{name: "ephemeral workspace allowlist", epoch: 1, guard: &pb.PolicyGuardrails{AllowedWorkspaceModes: []pb.WorkspaceMode{docker}}},
		{name: "explicit local workspace", epoch: 1, policy: core.HybridPolicy{RemoteDispatchMode: "isolated_only"}, spec: &pb.RunSpec{Workspace: &pb.WorkspaceSpec{Mode: dir, LocalPath: "/host/source"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			k, _ := hybridFixture(t, &hybridDriver{open: func(spi.OpenRequest, *hybridSession) {
				t.Error("rejected run reached runtime")
			}}, nil)
			k.SetHybridPolicy(tc.policy)
			if err := k.ApplyCapabilityBundle(ctx, &pb.CapabilityBundle{Policy: tc.guard}); err != nil {
				t.Fatal(err)
			}
			if tc.spec == nil {
				tc.spec = &pb.RunSpec{}
			}
			tc.spec.RuntimeId = "fake"
			_, err := k.StartRun(ctx, tc.spec, tc.epoch)
			requirePolicyRejected(t, err)
			if tc.policy.RemoteDispatchMode == "isolated_only" && err.Error() != "remote dispatch mode isolated_only requires an isolated workspace" {
				t.Fatalf("isolation error: %v", err)
			}
		})
	}
}

func TestHybridSyncFloorAndDuration(t *testing.T) {
	ctx := t.Context()
	reqs := make(chan *pb.RunSpec, 3)
	k, _ := hybridFixture(t, &hybridDriver{open: func(req spi.OpenRequest, _ *hybridSession) { reqs <- req.Spec }}, nil)
	k.SetHybridPolicy(core.HybridPolicy{LocalSyncMode: full, RemoteDispatchMode: "isolated_only"})
	if err := k.ApplyCapabilityBundle(ctx, &pb.CapabilityBundle{Policy: &pb.PolicyGuardrails{
		MinLocalSyncMode: usage, MaxDurationSeconds: 1,
	}}); err != nil {
		t.Fatal(err)
	}
	started, err := k.StartRun(ctx, &pb.RunSpec{RuntimeId: "fake", LocalSyncMode: off}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if spec := <-reqs; spec.GetLocalSyncMode() != usage || spec.GetMaxDurationSeconds() != 1 {
		t.Fatalf("expected platform sync floor and default duration, got %v", spec)
	}
	leased, err := k.StartRun(ctx, &pb.RunSpec{RuntimeId: "fake", LocalSyncMode: full, Workspace: &pb.WorkspaceSpec{Mode: docker}}, 1)
	if err != nil {
		t.Fatal(err)
	}
	if spec := <-reqs; spec.GetLocalSyncMode() != off || spec.GetCollaborationMode() != shared {
		t.Fatalf("expected remote sync defaults, got %v", spec)
	}
	_, err = k.StartRun(ctx, &pb.RunSpec{RuntimeId: "fake", RunId: started.GetRunId(), Workspace: &pb.WorkspaceSpec{Mode: docker}}, 2)
	requirePolicyRejected(t, err)
	deadline, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := k.Subscribe(deadline, started.GetStreamId(), 0, true, func(*pb.RecordEnvelope) error { return nil }); err != nil {
		t.Fatal(err)
	}
	run, err := k.GetRunSummary(ctx, started.GetRunId())
	if err != nil || run.GetState() != failed || run.GetFailure().GetCode() != pb.FailureCode_FAILURE_CODE_TIMEOUT {
		t.Fatalf("duration must be enforced by the kernel: %v, %v", run, err)
	}
	remoteRun, err := k.GetRunSummary(ctx, leased.GetRunId())
	if err != nil || remoteRun.GetOrigin() != remote {
		t.Fatalf("remote origin = %v, %v", remoteRun, err)
	}
}

func TestHybridAdmissionCountsOpeningRuns(t *testing.T) {
	ctx := t.Context()
	entered, release := make(chan struct{}), make(chan struct{})
	releaseDriver := sync.OnceFunc(func() { close(release) })
	defer releaseDriver()
	k, _ := hybridFixture(t, &hybridDriver{open: func(req spi.OpenRequest, _ *hybridSession) {
		if req.Spec.GetRunId() == "remote-starting" {
			close(entered)
			<-release
		}
	}}, nil)
	k.SetHybridPolicy(core.HybridPolicy{MaxConcurrentRuns: 2, MaxRemoteConcurrentRuns: 1})
	done := make(chan error, 1)
	go func() {
		_, err := k.StartRun(ctx, &pb.RunSpec{RuntimeId: "fake", RunId: "remote-starting"}, 1)
		done <- err
	}()
	select {
	case <-entered:
	case err := <-done:
		t.Fatalf("first remote start: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("first remote run did not reach the runtime")
	}
	// Independent IDs avoid relying on any particular mapping to the kernel's
	// per-run lock stripes while the original remote start is blocked.
	const contenders = 8
	rejections := make(chan error, contenders)
	for range contenders {
		go func() {
			_, err := k.StartRun(ctx, &pb.RunSpec{RuntimeId: "fake"}, 1)
			rejections <- err
		}()
	}
	select {
	case err := <-rejections:
		requirePolicyRejected(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("remote quota did not reject a competing start")
	}
	releaseDriver()
	if err := <-done; err != nil {
		t.Fatalf("reserved run failed to start: %v", err)
	}
	for range contenders - 1 {
		requirePolicyRejected(t, <-rejections)
	}
	if _, err := k.StartRun(ctx, &pb.RunSpec{RuntimeId: "fake"}, 0); err != nil {
		t.Fatalf("remote quota should preserve a local slot: %v", err)
	}
	_, err := k.StartRun(ctx, &pb.RunSpec{RuntimeId: "fake"}, 0)
	requirePolicyRejected(t, err)
}

func waitForAssistantText(t *testing.T, k *core.Kernel, streamID, value string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	found := errors.New("reached assistant text")
	err := k.Subscribe(ctx, streamID, 0, true, func(rec *pb.RecordEnvelope) error {
		if event := rec.GetSemanticEvent(); event.GetKind() == text && event.GetText() == value {
			return found
		}
		return nil
	})
	if err != found {
		t.Fatalf("wait for assistant text %q: %v", value, err)
	}
}

func TestHybridInputWALEchoesAndSynthesis(t *testing.T) {
	const secret = "private-prompt-secret"
	for _, mode := range []string{"omit", "echo", "late echo"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			var session *hybridSession
			k, st := hybridFixture(t, &hybridDriver{mode: mode, open: func(req spi.OpenRequest, s *hybridSession) {
				session = s
				if mode == "echo" {
					s.events <- semantic(input, req.Spec.GetPrompt())
				}
				s.events <- semantic(text, "first response")
			}}, nil)
			started, err := k.StartRun(ctx, &pb.RunSpec{
				RuntimeId: "fake", Prompt: "prompt " + secret, RunCredentials: map[string]string{"key": secret},
			}, 0)
			if err != nil {
				t.Fatal(err)
			}
			runID := started.GetRunId()
			waitForAssistantText(t, k, started.GetStreamId(), "first response")
			for range 2 {
				res, err := k.DeliverInput(ctx, runID, "deliver", nil, &pb.DeliverInputCommand{Content: "deliver " + secret})
				if err != nil || !res.GetAccepted() {
					t.Fatalf("deliver = %v, %v", res, err)
				}
			}
			request := func(id string) {
				session.events <- interactionRecord(requested, &pb.InteractionRequest{RequestId: id})
				waitWaveRecord(t, k, started, func(r *pb.RecordEnvelope) bool {
					return r.GetControlEvent().GetKind() == requested && r.GetControlEvent().GetInteraction().GetRequestId() == id
				})
			}
			request("question")
			for range 2 {
				res, err := k.AnswerInteraction(ctx, runID, "answer", nil, &pb.AnswerInteractionCommand{RequestId: "question", AnswerText: "answer " + secret})
				if err != nil || !res.GetAccepted() {
					t.Fatalf("answer = %v, %v", res, err)
				}
			}
			if result, err := k.DeliverInput(ctx, runID, "reject-input", nil, &pb.DeliverInputCommand{InputId: "rejected", Content: "do not include"}); err != nil || result.GetAccepted() {
				t.Fatalf("rejected input = %v, %v", result, err)
			}
			request("rejected")
			if result, err := k.AnswerInteraction(ctx, runID, "reject-answer", nil, &pb.AnswerInteractionCommand{RequestId: "rejected"}); err != nil || result.GetAccepted() {
				t.Fatalf("rejected answer = %v, %v", result, err)
			}
			session.events <- semantic(text, "second response")
			if mode == "late echo" {
				session.events <- semantic(input, "prompt "+secret)
				session.events <- semantic(input, "deliver "+secret)
				session.events <- resolution("question", "answer "+secret)
			}
			waitForAssistantText(t, k, started.GetStreamId(), "second response")
			// The driver never echoes this input or emits another response.
			if result, err := k.DeliverInput(ctx, runID, "last", nil, &pb.DeliverInputCommand{InputId: "last", Content: "last " + secret}); err != nil || !result.GetAccepted() {
				t.Fatalf("terminal-flushed input = %v, %v", result, err)
			}
			if result, err := k.CancelRun(ctx, runID, "cancel", "", false); err != nil || !result.GetAccepted() {
				t.Fatalf("cancel = %v, %v", result, err)
			}
			records, err := st.ListRecordsAfter(ctx, started.GetStreamId(), 0, 32)
			if err != nil {
				t.Fatal(err)
			}
			var inputs []string
			var resolutions int
			for i, rec := range records {
				if rec.GetSeq() != uint64(i+1) || strings.Contains(rec.String(), secret) {
					t.Fatalf("unsafe/non-contiguous WAL at %d: %v", i, rec)
				}
				if event := rec.GetSemanticEvent(); event.GetKind() == input {
					inputs = append(inputs, event.GetText())
					if !rec.GetRedacted() {
						t.Fatalf("expected redaction on %v", rec)
					}
				}
				if event := rec.GetControlEvent(); event.GetKind() == resolve {
					resolutions++
					if event.GetInteraction().GetRequestId() != "question" || event.GetMessage() != "answer [REDACTED]" {
						t.Fatalf("resolution = %v", event)
					}
				}
			}
			if !slices.Equal(inputs, []string{"prompt [REDACTED]", "deliver [REDACTED]", "last [REDACTED]"}) ||
				resolutions != 1 || records[0].GetSemanticEvent().GetKind() != input || records[1].GetSemanticEvent().GetKind() != text ||
				records[2].GetSemanticEvent().GetKind() != input || records[3].GetControlEvent().GetKind() != requested ||
				records[4].GetControlEvent().GetKind() != resolve || records[5].GetControlEvent().GetKind() != requested ||
				records[6].GetSemanticEvent().GetKind() != text ||
				records[len(records)-1].GetControlEvent().GetKind() != pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL {
				t.Fatalf("unexpected WAL ordering or counts: %v", records)
			}
		})
	}
}

func TestHybridCollaborationGate(t *testing.T) {
	ctx := t.Context()
	bus := events.NewBus()
	var changes []spi.Event
	bus.Subscribe(func(_ context.Context, event spi.Event) {
		if event.Kind == spi.EventCollaborationUpdated {
			changes = append(changes, event)
		}
	})
	driver := &hybridDriver{}
	k, st := hybridFixture(t, driver, bus)
	run, err := k.StartRun(ctx, &pb.RunSpec{RuntimeId: "fake"}, 0)
	if err != nil {
		t.Fatal(err)
	}
	runID := run.GetRunId()
	remoteInput := func(id string, accepted bool) {
		t.Helper()
		result, err := k.ExecuteCommand(ctx, &pb.CommandEnvelope{
			RunId: runID, CommandId: id, Command: &pb.CommandEnvelope_DeliverInput{DeliverInput: &pb.DeliverInputCommand{Content: id}},
		})
		if err != nil || result.GetAccepted() != accepted || (!accepted &&
			(result.GetFailure().GetCode() != pb.FailureCode_FAILURE_CODE_COLLABORATION_DISABLED || result.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_FAILED)) {
			t.Fatalf("%s = %v, %v", id, result, err)
		}
	}
	remoteInput("local-only", false)
	if result, found, err := st.GetCommandResult(ctx, "local-only"); err != nil || !found ||
		result.GetFailure().GetCode() != pb.FailureCode_FAILURE_CODE_COLLABORATION_DISABLED {
		t.Fatalf("persisted refusal = %v, %t, %v", result, found, err)
	}
	change := func(mode pb.CollaborationMode) {
		t.Helper()
		summary, err := k.SetRunCollaboration(ctx, runID, mode)
		if err != nil || summary.GetCollaborationMode() != mode {
			t.Fatalf("collaboration = %v, %v", summary, err)
		}
	}
	change(shared)
	remoteInput("local-only", false)
	remoteInput("shared", true)
	remoteInput("shared", true)
	if err := k.ApplyCapabilityBundle(ctx, &pb.CapabilityBundle{Policy: &pb.PolicyGuardrails{}}); err != nil {
		t.Fatal(err)
	}
	remoteInput("blocked-by-policy", false)
	_, err = k.SetRunCollaboration(ctx, runID, shared)
	requirePolicyRejected(t, err)
	change(only)
	remoteInput("disabled-again", false)
	if res, err := k.DeliverInput(ctx, runID, "direct", nil, &pb.DeliverInputCommand{Content: "direct"}); err != nil || !res.GetAccepted() {
		t.Fatalf("local input = %v, %v", res, err)
	}
	if driver.deliverCalls.Load() != 2 || len(changes) != 2 || changes[0].CollaborationMode != shared || changes[1].CollaborationMode != only ||
		changes[0].RunID != runID || changes[0].SessionID != run.GetSessionId() || changes[0].StreamID != run.GetStreamId() ||
		changes[0].RuntimeID != "fake" {
		t.Fatalf("collaboration activity = %d, %+v", driver.deliverCalls.Load(), changes)
	}
	_, err = k.SetRunCollaboration(ctx, runID, pb.CollaborationMode_COLLABORATION_MODE_UNSPECIFIED)
	requirePolicyRejected(t, err)
	leased, err := k.StartRun(ctx, &pb.RunSpec{RuntimeId: "fake"}, 1)
	if err != nil {
		t.Fatal(err)
	}
	_, err = k.SetRunCollaboration(ctx, leased.GetRunId(), only)
	requirePolicyRejected(t, err)
}

func TestHybridListRunsFiltersPaginationAndLegacyDefaults(t *testing.T) {
	ctx := t.Context()
	k, st := hybridFixture(t, &hybridDriver{}, nil)
	now := time.Now().UTC()
	for _, fixture := range []struct {
		id, session string
		epoch       int64
		state       pb.RunState
	}{
		{id: "d", session: "target", state: running},
		{id: "c", session: "target", state: failed},
		{id: "b", session: "target", state: running},
		{id: "a", session: "target", state: running, epoch: 1},
		{id: "e", session: "other", state: running},
		{id: "f", session: "target", state: pb.RunState_RUN_STATE_SUCCEEDED},
	} {
		rec := spi.RunRecord{
			RunID: fixture.id, SessionID: fixture.session, RuntimeID: "fake", StreamID: fixture.id + "-stream",
			LeaseEpoch: fixture.epoch, State: fixture.state, StartedAt: now, UpdatedAt: now,
		}
		if err := st.CreateEventStream(ctx, rec.StreamID, "", rec.RunID, rec.SessionID); err != nil {
			t.Fatal(err)
		}
		if err := st.UpsertRun(ctx, rec); err != nil {
			t.Fatal(err)
		}
	}
	req := &pb.ListRunsRequest{Origin: local, States: []pb.RunState{running, failed}, SessionId: "target", Limit: 2}
	first, err := k.ListRuns(ctx, req)
	if err != nil || len(first.GetRuns()) != 2 || first.GetRuns()[0].GetRunId() != "d" ||
		first.GetRuns()[1].GetRunId() != "c" || first.GetNextCursor() == "" {
		t.Fatalf("first page = %v, %v", first, err)
	}
	req.Cursor = first.GetNextCursor()
	next, err := k.ListRuns(ctx, req)
	if err != nil || len(next.GetRuns()) != 1 || next.GetRuns()[0].GetRunId() != "b" || next.GetNextCursor() != "" {
		t.Fatalf("second page = %v, %v", next, err)
	}
	req.Cursor = "invalid!"
	if _, err := k.ListRuns(ctx, req); err == nil {
		t.Fatal("invalid cursor was accepted")
	}
	summary, err := k.GetRunSummary(ctx, "a")
	if err != nil || summary.GetOrigin() != remote || summary.GetCollaborationMode() != only || summary.GetLocalSyncMode() != off {
		t.Fatalf("legacy remote summary = %v, %v", summary, err)
	}
	summary, err = k.SetRunCollaboration(ctx, "d", shared)
	if err != nil || summary.GetOrigin() != local || summary.GetCollaborationMode() != shared || summary.GetLocalSyncMode() != off {
		t.Fatalf("legacy local collaboration = %v, %v", summary, err)
	}
}

func TestHybridCachedCapabilityBundleAcrossRestart(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "hybrid.db")
	st := openRecoveryStore(t, path)
	first := newHybridKernel(t, st, nil, &hybridDriver{})
	policy := core.HybridPolicy{Profile: "cached"}
	first.SetHybridPolicy(policy)
	if err := first.LoadCachedCapabilityBundle(ctx); err != nil || first.ActiveCapabilityBundle() != nil {
		t.Fatalf("empty cache = %v, %v", first.ActiveCapabilityBundle(), err)
	}
	if err := first.ApplyCapabilityBundle(ctx, &pb.CapabilityBundle{
		BundleVersion: "cached-v1", McpServers: []*pb.McpServerSpec{{Name: "cached", BearerToken: "cached-sensitive"}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := first.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	var loaded atomic.Bool
	reopened := openRecoveryStore(t, path)
	second := newHybridKernel(t, reopened, nil, &hybridDriver{open: func(req spi.OpenRequest, _ *hybridSession) {
		loaded.Store(req.Spec.GetMcpServers()[0].GetBearerToken() == "cached-sensitive")
	}})
	second.SetHybridPolicy(policy)
	if err := second.LoadCachedCapabilityBundle(ctx); err != nil || second.CapabilityBundleVersion() != "cached-v1" ||
		second.ActiveCapabilityBundle().GetMcpServers()[0].GetBearerToken() != "" {
		t.Fatalf("reopened cache = %v, %v", second.ActiveCapabilityBundle(), err)
	}
	if _, err := second.StartRun(ctx, &pb.RunSpec{RuntimeId: "fake"}, 0); err != nil || !loaded.Load() {
		t.Fatalf("cached capability was not injected: %v", err)
	}
	second.SetHybridPolicy(core.HybridPolicy{Profile: "other"})
	if err := second.LoadCachedCapabilityBundle(ctx); err != nil || second.ActiveCapabilityBundle() != nil {
		t.Fatalf("cross-profile cache = %v, %v", second.ActiveCapabilityBundle(), err)
	}
}

func TestRemoteConversationGetsEmptyRunWorkspace(t *testing.T) {
	var path string
	k, _ := hybridFixture(t, &hybridDriver{open: func(req spi.OpenRequest, _ *hybridSession) {
		path = req.ResolvedWorkdir
		if filepath.Base(path) != req.Spec.GetRunId() || filepath.Base(filepath.Dir(path)) != "ephemeral" {
			t.Fatalf("invalid run directory %q", path)
		}
		if files, err := os.ReadDir(path); err != nil || len(files) != 0 {
			t.Fatalf("workspace must start empty: %v, %v", files, err)
		}
		if err := os.WriteFile(filepath.Join(path, "run-output"), []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}}, nil)
	for _, workspace := range []*pb.WorkspaceSpec{nil, {}, {Mode: pb.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE}, {Mode: dir}} {
		run, err := k.StartRun(t.Context(), &pb.RunSpec{RuntimeId: "fake", SessionId: "conversation", Workspace: workspace}, 1)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := k.CancelRun(t.Context(), run.GetRunId(), "stop-"+run.GetRunId(), "test complete", true); err != nil {
			t.Fatal(err)
		}
		if got := waitWaveTerminal(t, k, run).GetCleanupState(); got != pb.CleanupState_CLEANUP_STATE_CONFIRMED {
			t.Fatalf("cleanup state = %v", got)
		}
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("run directory remains: %v", err)
		}
	}
}
