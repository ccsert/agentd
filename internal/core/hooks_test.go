package core_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

type lifecycleHook struct {
	name        string
	priority    int
	points      []pb.HookPoint
	policy      pb.HookFailurePolicy
	timeout     time.Duration
	start       func(context.Context, *pb.BeforeStartRunRequest) (*pb.BeforeStartRunResponse, error)
	prepared    func(*pb.AfterWorkspacePrepareRequest) *pb.AfterWorkspacePrepareResponse
	deliver     func(*pb.BeforeDeliverInputRequest) *pb.BeforeDeliverInputResponse
	interaction func(*pb.EvaluateInteractionRequest) (*pb.EvaluateInteractionResponse, error)
	complete    func(*pb.AfterRunCompletedRequest) *pb.AfterRunCompletedResponse
}

func (h lifecycleHook) Name() string                        { return h.name }
func (h lifecycleHook) Priority() int                       { return h.priority }
func (h lifecycleHook) Points() []pb.HookPoint              { return h.points }
func (h lifecycleHook) FailurePolicy() pb.HookFailurePolicy { return h.policy }
func (h lifecycleHook) Timeout() time.Duration              { return h.timeout }
func (h lifecycleHook) BeforeStartRun(ctx context.Context, r *pb.BeforeStartRunRequest) (*pb.BeforeStartRunResponse, error) {
	return h.start(ctx, r)
}
func (h lifecycleHook) AfterWorkspacePrepare(_ context.Context, r *pb.AfterWorkspacePrepareRequest) (*pb.AfterWorkspacePrepareResponse, error) {
	return h.prepared(r), nil
}
func (h lifecycleHook) BeforeDeliverInput(_ context.Context, r *pb.BeforeDeliverInputRequest) (*pb.BeforeDeliverInputResponse, error) {
	return h.deliver(r), nil
}
func (h lifecycleHook) EvaluateInteraction(_ context.Context, r *pb.EvaluateInteractionRequest) (*pb.EvaluateInteractionResponse, error) {
	return h.interaction(r)
}
func (h lifecycleHook) AfterRunCompleted(_ context.Context, r *pb.AfterRunCompletedRequest) (*pb.AfterRunCompletedResponse, error) {
	return h.complete(r), nil
}

type cleaningWorkspace struct {
	hybridWorkspace
	onCleanup func()
}

func (w cleaningWorkspace) Name() string { return "cleaning-workspace" }
func (w cleaningWorkspace) Prepare(ctx context.Context, id string, spec *pb.WorkspaceSpec) (spi.PreparedWorkspace, error) {
	p, err := w.hybridWorkspace.Prepare(ctx, id, spec)
	p.Driver = w.Name()
	return p, err
}
func (w cleaningWorkspace) Cleanup(context.Context, string, spi.PreparedWorkspace) error {
	w.onCleanup()
	return nil
}

func TestLifecycleHooksEndToEnd(t *testing.T) {
	const original = "original-credential-123"
	const injected = "new-hook-credential-456"
	const preparedSecret = "prepared-credential-789"
	ctx := t.Context()
	var order []string
	var completed atomic.Bool
	var cleaned atomic.Bool
	sessionCh := make(chan *hybridSession, 1)
	d := &hybridDriver{mode: "echo", open: func(req spi.OpenRequest, s *hybridSession) {
		if got := req.Spec.GetRunCredentials()["generated"]; got != injected {
			t.Errorf("credential not applied: %q", got)
		}
		if got := req.Spec.GetWorkspace().GetEnvVars()["CUSTOM"]; got != preparedSecret {
			t.Errorf("environment not applied: %q", got)
		}
		sessionCh <- s
	}}
	k, st := hybridFixture(t, d, nil)
	k.Workspaces().MustRegister(cleaningWorkspace{hybridWorkspace{dir}, func() {
		if !completed.Load() {
			t.Error("cleanup ran before completion hook")
		}
		meta, found, err := st.GetRunHybridMeta(context.Background(), "hook-run")
		if err != nil || !found || meta.Metadata["archive"] == "" || strings.Contains(meta.Metadata["archive"], preparedSecret) {
			t.Errorf("cleanup observed invalid metadata: %v %v %v", meta.Metadata, found, err)
		}
		cleaned.Store(true)
	}})
	first := lifecycleHook{name: "alpha", priority: -1, points: []pb.HookPoint{pb.HookPoint_HOOK_POINT_BEFORE_START_RUN}, start: func(_ context.Context, r *pb.BeforeStartRunRequest) (*pb.BeforeStartRunResponse, error) {
		order = append(order, "alpha")
		if strings.Contains(r.String(), original) || r.GetSpec().GetRunCredentials() != nil || r.GetSpec().GetMcpServers()[0].GetBearerToken() != "" || r.GetSpec().GetWorkspace().GetEnvVars()["CUSTOM"] == "ordinary-value" {
			t.Errorf("unscrubbed request: %s", r)
		}
		return &pb.BeforeStartRunResponse{Allow: true, Patch: &pb.RunSpecPatch{ExtraRunCredentials: map[string]string{"generated": injected}, AppendSystemInstructions: injected}}, nil
	}}
	last := lifecycleHook{name: "zeta", priority: -1, points: []pb.HookPoint{pb.HookPoint_HOOK_POINT_BEFORE_START_RUN, pb.HookPoint_HOOK_POINT_AFTER_WORKSPACE_PREPARE, pb.HookPoint_HOOK_POINT_BEFORE_DELIVER_INPUT, pb.HookPoint_HOOK_POINT_EVALUATE_INTERACTION, pb.HookPoint_HOOK_POINT_AFTER_RUN_COMPLETED},
		start: func(_ context.Context, r *pb.BeforeStartRunRequest) (*pb.BeforeStartRunResponse, error) {
			order = append(order, "zeta")
			if strings.Contains(r.String(), injected) {
				t.Error("new credential leaked to next hook")
			}
			return &pb.BeforeStartRunResponse{Allow: true}, nil
		},
		prepared: func(r *pb.AfterWorkspacePrepareRequest) *pb.AfterWorkspacePrepareResponse {
			if r.GetPrepared().GetDriver() != "cleaning-workspace" || strings.Contains(r.String(), "ordinary-value") {
				t.Errorf("invalid prepared request: %s", r)
			}
			return &pb.AfterWorkspacePrepareResponse{Allow: true, ExtraEnv: map[string]string{"CUSTOM": preparedSecret}}
		},
		deliver: func(r *pb.BeforeDeliverInputRequest) *pb.BeforeDeliverInputResponse {
			if strings.Contains(r.String(), preparedSecret) {
				t.Error("prepared secret leaked to delivery hook")
			}
			if r.GetInput().GetInputId() == "blocked" {
				return &pb.BeforeDeliverInputResponse{DenyReason: "blocked"}
			}
			return &pb.BeforeDeliverInputResponse{Allow: true, MutatedInput: &pb.DeliverInputCommand{Content: "changed"}}
		},
		interaction: func(r *pb.EvaluateInteractionRequest) (*pb.EvaluateInteractionResponse, error) {
			if strings.Contains(r.String(), preparedSecret) {
				t.Error("interaction prompt leaked env")
			}
			return &pb.EvaluateInteractionResponse{Action: pb.InteractionHookAction_INTERACTION_HOOK_ACTION_AUTO_ANSWER, Answer: &pb.AnswerInteractionCommand{RequestId: "redirect", Approved: true, AnswerText: "auto"}, Responder: &pb.ActorRef{ActorId: "forged"}}, nil
		},
		complete: func(r *pb.AfterRunCompletedRequest) *pb.AfterRunCompletedResponse {
			if r.GetSummary().GetCompletedAt() == nil || r.GetPreparedWorkspace().GetDriver() != "cleaning-workspace" {
				t.Errorf("invalid completion request: %s", r)
			}
			completed.Store(true)
			return &pb.AfterRunCompletedResponse{ExtraMetadata: map[string]string{"archive": "archived " + preparedSecret}}
		}}
	k.WithLifecycleHooks(last, first)
	run, err := k.StartRun(ctx, &pb.RunSpec{RunId: "hook-run", RuntimeId: "fake", Prompt: original, RunCredentials: map[string]string{"original": original}, Workspace: &pb.WorkspaceSpec{EnvVars: map[string]string{"CUSTOM": "ordinary-value"}}, McpServers: []*pb.McpServerSpec{{Name: "server", BearerToken: original, Env: map[string]string{"CUSTOM": "hidden"}}}}, 0)
	if err != nil || !slices.Equal(order, []string{"alpha", "zeta"}) {
		t.Fatalf("start: %v, order %v", err, order)
	}
	s := <-sessionCh
	res, err := k.DeliverInput(ctx, run.GetRunId(), "blocked-command", nil, &pb.DeliverInputCommand{InputId: "blocked"})
	if err != nil || res.GetFailure().GetCode() != pb.FailureCode_FAILURE_CODE_HOOK_REJECTED || d.deliverCalls.Load() != 0 {
		t.Fatalf("denied delivery: %v %v", res, err)
	}
	res, err = k.DeliverInput(ctx, run.GetRunId(), "allowed-command", nil, &pb.DeliverInputCommand{InputId: "input", Content: preparedSecret, Mode: pb.DeliveryMode_DELIVERY_MODE_INTERRUPT})
	if err != nil || !res.GetAccepted() {
		t.Fatalf("delivery: %v %v", res, err)
	}
	s.events <- hookInteractionRecord(preparedSecret)
	s.events <- hookInteractionRecord(preparedSecret)
	awaitHookCondition(t, func() bool { return s.answerCalls.Load() == 1 })
	if err := k.Shutdown(ctx); err != nil || !cleaned.Load() {
		t.Fatalf("shutdown: %v, cleanup %v", err, cleaned.Load())
	}
	records, err := st.ListRecordsAfter(ctx, run.GetStreamId(), 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	var answered int
	for _, record := range records {
		event := record.GetControlEvent()
		if event.GetSender().GetKind() == "hook" {
			answered++
			if event.GetSender().GetActorId() != "hook:zeta" || event.GetInteraction().GetRequestId() != "question" {
				t.Fatalf("forged interaction response: %v", event)
			}
		}
	}
	if answered != 1 || s.answerCalls.Load() != 1 {
		t.Fatalf("duplicate or missing interaction answer: WAL=%d runtime=%d", answered, s.answerCalls.Load())
	}
	summary, err := k.GetRunSummary(ctx, run.GetRunId())
	if err != nil || summary.GetWorkspaceSummary().GetDriver() != "cleaning-workspace" {
		t.Fatalf("workspace summary: %v %v", summary, err)
	}
}

func hookInteractionRecord(prompt string) *pb.RecordEnvelope {
	return &pb.RecordEnvelope{Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
		Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED, Interaction: &pb.InteractionRequest{RequestId: "question", Prompt: prompt},
	}}}
}

func awaitHookCondition(t *testing.T, ready func() bool) {
	t.Helper()
	end := time.Now().Add(3 * time.Second)
	for !ready() {
		if time.Now().After(end) {
			t.Fatal("hook condition timed out")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestLifecycleHookStartFailures(t *testing.T) {
	const open = pb.HookFailurePolicy_HOOK_FAILURE_POLICY_FAIL_OPEN
	for _, tt := range []struct {
		name     string
		policy   pb.HookFailurePolicy
		response *pb.BeforeStartRunResponse
		timeout  bool
		want     pb.FailureCode
	}{
		{name: "closed timeout", timeout: true, want: pb.FailureCode_FAILURE_CODE_HOOK_REJECTED},
		{name: "open timeout", timeout: true, policy: open},
		{name: "explicit denial despite open policy", policy: open, response: &pb.BeforeStartRunResponse{DenyReason: "denied"}, want: pb.FailureCode_FAILURE_CODE_HOOK_REJECTED},
		{name: "guardrails reapplied", response: &pb.BeforeStartRunResponse{Allow: true, Patch: &pb.RunSpecPatch{ModelOverride: "forbidden"}}, want: pb.FailureCode_FAILURE_CODE_POLICY_REJECTED},
		{name: "locked MCP override", response: &pb.BeforeStartRunResponse{Allow: true, Patch: &pb.RunSpecPatch{ExtraMcpServers: []*pb.McpServerSpec{{Name: "locked"}}}}, want: pb.FailureCode_FAILURE_CODE_HOOK_REJECTED},
	} {
		t.Run(tt.name, func(t *testing.T) {
			k, _ := hybridFixture(t, &hybridDriver{}, nil)
			if err := k.ApplyCapabilityBundle(t.Context(), &pb.CapabilityBundle{BundleVersion: "one", Policy: &pb.PolicyGuardrails{AllowedModels: []string{"allowed"}}, McpServers: []*pb.McpServerSpec{{Name: "locked", Locked: true}}}); err != nil {
				t.Fatal(err)
			}
			k.WithLifecycleHooks(lifecycleHook{name: "gate", policy: tt.policy, timeout: 15 * time.Millisecond, points: []pb.HookPoint{pb.HookPoint_HOOK_POINT_BEFORE_START_RUN}, start: func(ctx context.Context, _ *pb.BeforeStartRunRequest) (*pb.BeforeStartRunResponse, error) {
				if tt.timeout {
					<-ctx.Done()
					return nil, ctx.Err()
				}
				return tt.response, nil
			}})
			_, err := k.StartRun(t.Context(), &pb.RunSpec{RuntimeId: "fake", Model: "allowed"}, 0)
			if tt.want == 0 {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			var policy *core.PolicyError
			if !errors.As(err, &policy) || policy.Code != tt.want {
				t.Fatalf("want %v, got %v", tt.want, err)
			}
		})
	}
}

func TestWorkspaceHookDenialRollsBack(t *testing.T) {
	var cleaned bool
	k, _ := hybridFixture(t, &hybridDriver{open: func(spi.OpenRequest, *hybridSession) { t.Error("runtime opened after denial") }}, nil)
	k.Workspaces().MustRegister(cleaningWorkspace{hybridWorkspace{dir}, func() { cleaned = true }})
	k.WithLifecycleHooks(lifecycleHook{name: "prepare-gate", points: []pb.HookPoint{pb.HookPoint_HOOK_POINT_AFTER_WORKSPACE_PREPARE}, prepared: func(*pb.AfterWorkspacePrepareRequest) *pb.AfterWorkspacePrepareResponse {
		return &pb.AfterWorkspacePrepareResponse{DenyReason: "denied"}
	}})
	_, err := k.StartRun(t.Context(), &pb.RunSpec{RuntimeId: "fake", Workspace: &pb.WorkspaceSpec{}}, 0)
	var policy *core.PolicyError
	if !errors.As(err, &policy) || policy.Code != pb.FailureCode_FAILURE_CODE_HOOK_REJECTED || !cleaned {
		t.Fatalf("prepare denial: %v, cleanup %v", err, cleaned)
	}
}

func TestInteractionHookFailurePolicy(t *testing.T) {
	for _, policy := range []pb.HookFailurePolicy{pb.HookFailurePolicy_HOOK_FAILURE_POLICY_UNSPECIFIED, pb.HookFailurePolicy_HOOK_FAILURE_POLICY_FAIL_CLOSED} {
		t.Run(policy.String(), func(t *testing.T) {
			var session *hybridSession
			k, _ := hybridFixture(t, &hybridDriver{mode: "echo", open: func(_ spi.OpenRequest, s *hybridSession) { session = s }}, nil)
			passed := make(chan struct{})
			next := lifecycleHook{name: "next", priority: 1, points: []pb.HookPoint{pb.HookPoint_HOOK_POINT_EVALUATE_INTERACTION}, interaction: func(*pb.EvaluateInteractionRequest) (*pb.EvaluateInteractionResponse, error) {
				close(passed)
				return &pb.EvaluateInteractionResponse{}, nil
			}}
			k.WithLifecycleHooks(next, lifecycleHook{name: "failing", policy: policy, points: next.points, interaction: func(*pb.EvaluateInteractionRequest) (*pb.EvaluateInteractionResponse, error) {
				return nil, errors.New("failure")
			}})
			if _, err := k.StartRun(t.Context(), &pb.RunSpec{RuntimeId: "fake"}, 0); err != nil {
				t.Fatal(err)
			}
			session.events <- hookInteractionRecord("approve?")
			if policy == pb.HookFailurePolicy_HOOK_FAILURE_POLICY_FAIL_CLOSED {
				awaitHookCondition(t, func() bool { return session.answerCalls.Load() == 1 })
				select {
				case <-passed:
					t.Error("denial did not stop the chain")
				default:
				}
			} else {
				select {
				case <-passed:
				case <-time.After(3 * time.Second):
					t.Fatal("default policy did not continue")
				}
				if session.answerCalls.Load() != 0 {
					t.Fatal("default policy answered interaction")
				}
			}
		})
	}
}

func TestStartHookInjectsEnvironmentWithoutPreparingWorkspace(t *testing.T) {
	k, _ := hybridFixture(t, &hybridDriver{open: func(req spi.OpenRequest, _ *hybridSession) {
		if req.Spec.GetWorkspace().GetEnvVars()["INJECTED"] != "hook-value" || req.ResolvedWorkdir != "" {
			t.Errorf("unexpected runtime workspace: %q", req.ResolvedWorkdir)
		}
	}}, nil)
	k.Workspaces().MustRegister(cleaningWorkspace{hybridWorkspace{dir}, func() { t.Error("created a workspace for an environment-only patch") }})
	k.WithLifecycleHooks(lifecycleHook{name: "inject", points: []pb.HookPoint{pb.HookPoint_HOOK_POINT_BEFORE_START_RUN}, start: func(context.Context, *pb.BeforeStartRunRequest) (*pb.BeforeStartRunResponse, error) {
		return &pb.BeforeStartRunResponse{Allow: true, Patch: &pb.RunSpecPatch{ExtraEnv: map[string]string{"INJECTED": "hook-value"}}}, nil
	}})
	run, err := k.StartRun(t.Context(), &pb.RunSpec{RuntimeId: "fake"}, 0)
	if err != nil {
		t.Fatal(err)
	}
	summary, err := k.GetRunSummary(t.Context(), run.GetRunId())
	if err != nil || summary.GetWorkspaceSummary() != nil {
		t.Fatalf("summary: %v, %v", summary, err)
	}
}

func TestReplaceLifecycleHooks(t *testing.T) {
	k := core.NewKernel(nil, nil, nil, nil).WithLifecycleHooks(lifecycleHook{name: "old"})
	hooks := []spi.LifecycleHook{lifecycleHook{name: "last", priority: 10}, nil, lifecycleHook{name: "first"}}
	k.ReplaceLifecycleHooks(hooks)
	hooks[2] = nil
	got := k.LifecycleHooks()
	if len(got) != 2 || got[0].Name() != "first" || got[1].Name() != "last" {
		t.Fatalf("unexpected replacement hooks: %v", got)
	}
	k.ReplaceLifecycleHooks(nil)
	if len(k.LifecycleHooks()) != 0 {
		t.Fatal("hooks were not cleared")
	}
}
