package core_test

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	toolStarted        = pb.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_STARTED
	toolCompleted      = pb.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_COMPLETED
	requested          = pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED
	resolved           = pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_RESOLVED
	idleTimeout        = pb.FailureCode_FAILURE_CODE_IDLE_TIMEOUT
	interactionTimeout = pb.FailureCode_FAILURE_CODE_INTERACTION_TIMEOUT
)

type watchdogSession struct {
	*fakeSession
	answers     chan *pb.AnswerInteractionCommand
	answerError error
	aborts      atomic.Int32
}

func (s *watchdogSession) AnswerInteraction(_ context.Context, command *pb.AnswerInteractionCommand) error {
	s.answers <- proto.CloneOf(command)
	return s.answerError
}

func (s *watchdogSession) Abort(ctx context.Context, reason string) error {
	s.aborts.Add(1)
	return s.fakeSession.Abort(ctx, reason)
}

func watchdogFixture(t *testing.T, spec *pb.RunSpec, answerError error) (*core.Kernel, *pb.StartRunResponse, *watchdogSession) {
	t.Helper()
	st := openRecoveryStore(t, filepath.Join(t.TempDir(), "state.db"))
	sess := &watchdogSession{
		fakeSession: &fakeSession{events: make(chan *pb.RecordEnvelope, 16)},
		answers:     make(chan *pb.AnswerInteractionCommand, 8), answerError: answerError,
	}
	reg := spi.NewRuntimeRegistry()
	reg.MustRegister(&sessionDriver{session: sess})
	k := core.NewKernel(reg, nil, st, nil)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := k.Shutdown(ctx); err != nil {
			t.Error(err)
		}
	})
	spec.RuntimeId = "fake"
	run, err := k.StartRun(t.Context(), spec, 1)
	if err != nil {
		t.Fatal(err)
	}
	return k, run, sess
}

func toolRecord(kind pb.SemanticEventKind, id string) *pb.RecordEnvelope {
	return &pb.RecordEnvelope{Payload: &pb.RecordEnvelope_SemanticEvent{SemanticEvent: &pb.SemanticEvent{
		Kind: kind, ToolCallId: id,
	}}}
}

func interactionRecord(kind pb.ControlEventKind, request *pb.InteractionRequest) *pb.RecordEnvelope {
	return &pb.RecordEnvelope{Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
		Kind: kind, Interaction: request,
	}}}
}

func waitWaveRecord(t *testing.T, k *core.Kernel, run *pb.StartRunResponse, match func(*pb.RecordEnvelope) bool) *pb.RecordEnvelope {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	found := errors.New("wanted WAL record")
	var matched *pb.RecordEnvelope
	err := k.Subscribe(ctx, run.GetStreamId(), 0, true, func(rec *pb.RecordEnvelope) error {
		if match(rec) {
			matched = rec
			return found
		}
		return nil
	})
	if !errors.Is(err, found) {
		t.Fatalf("record absent from WAL: %v", err)
	}
	return matched
}

func waitWaveTerminal(t *testing.T, k *core.Kernel, run *pb.StartRunResponse) *pb.GetRunResponse {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 7*time.Second)
	defer cancel()
	if err := k.Subscribe(ctx, run.GetStreamId(), 0, true, func(*pb.RecordEnvelope) error { return nil }); err != nil {
		t.Fatal(err)
	}
	got, err := k.GetRun(ctx, run.GetRunId())
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func requireWaveRunning(t *testing.T, k *core.Kernel, run *pb.StartRunResponse, duration time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), duration)
	defer cancel()
	err := k.Subscribe(ctx, run.GetStreamId(), 0, true, func(*pb.RecordEnvelope) error { return nil })
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("run stopped before %s: %v", duration, err)
	}
}

func requireIdleFailure(t *testing.T, run *pb.GetRunResponse, phase, seconds, open string) {
	t.Helper()
	failure := run.GetFailure()
	details := failure.GetDetails()
	if run.GetState() != failed || failure.GetCode() != idleTimeout || !failure.GetRetryable() ||
		details["watchdog_phase"] != phase || details["timeout_seconds"] != seconds || details["open_tool_calls"] != open ||
		phase == "active" && !strings.Contains(failure.GetMessage(), "active stream") ||
		phase == "tool" && !strings.Contains(failure.GetMessage(), "tool execution") {
		t.Fatalf("idle watchdog outcome: %v", run)
	}
}

func TestIdleWatchdogPhases(t *testing.T) {
	t.Run("active stall", func(t *testing.T) {
		t.Parallel()
		k, run, s := watchdogFixture(t, &pb.RunSpec{IdleTimeoutSeconds: 1}, nil)
		requireIdleFailure(t, waitWaveTerminal(t, k, run), "active", "1", "0")
		if s.aborts.Load() != 1 {
			t.Fatal("idle stop did not abort the runtime")
		}
	})
	t.Run("tool timeout with deduplicated and anonymous calls", func(t *testing.T) {
		t.Parallel()
		k, run, s := watchdogFixture(t, &pb.RunSpec{IdleTimeoutSeconds: 4, ToolIdleTimeoutSeconds: 1}, nil)
		for _, record := range []*pb.RecordEnvelope{
			toolRecord(toolStarted, "id"), toolRecord(toolStarted, "id"),
			toolRecord(toolCompleted, "unknown"), toolRecord(toolStarted, ""), toolRecord(toolStarted, ""),
			toolRecord(toolCompleted, ""),
		} {
			s.events <- record
		}
		requireIdleFailure(t, waitWaveTerminal(t, k, run), "tool", "1", "2")
	})
	t.Run("zero tool timeout pauses then resumes active timeout", func(t *testing.T) {
		t.Parallel()
		k, run, s := watchdogFixture(t, &pb.RunSpec{IdleTimeoutSeconds: 1}, nil)
		s.events <- toolRecord(toolStarted, "id")
		requireWaveRunning(t, k, run, 1200*time.Millisecond)
		s.events <- toolRecord(toolCompleted, "id")
		requireIdleFailure(t, waitWaveTerminal(t, k, run), "active", "1", "0")
	})
	t.Run("persisted nonsemantic record resets active clock", func(t *testing.T) {
		t.Parallel()
		k, run, s := watchdogFixture(t, &pb.RunSpec{IdleTimeoutSeconds: 1}, nil)
		requireWaveRunning(t, k, run, 500*time.Millisecond)
		s.events <- &pb.RecordEnvelope{Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
			Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_USAGE_REPORTED,
		}}}
		waitWaveRecord(t, k, run, func(r *pb.RecordEnvelope) bool {
			return r.GetControlEvent().GetKind() == pb.ControlEventKind_CONTROL_EVENT_KIND_USAGE_REPORTED
		})
		requireWaveRunning(t, k, run, 700*time.Millisecond)
		requireIdleFailure(t, waitWaveTerminal(t, k, run), "active", "1", "0")
	})
	t.Run("multiple interactions pause tool timer until all resolve", func(t *testing.T) {
		t.Parallel()
		k, run, s := watchdogFixture(t, &pb.RunSpec{IdleTimeoutSeconds: 1, ToolIdleTimeoutSeconds: 1, InteractionTimeoutSeconds: 4}, nil)
		s.events <- toolRecord(toolStarted, "tool")
		for _, id := range []string{"first", "second"} {
			s.events <- interactionRecord(requested, &pb.InteractionRequest{RequestId: id})
		}
		s.events <- interactionRecord(resolved, &pb.InteractionRequest{RequestId: "first"})
		requireWaveRunning(t, k, run, 1200*time.Millisecond)
		s.events <- interactionRecord(resolved, &pb.InteractionRequest{RequestId: "second"})
		requireIdleFailure(t, waitWaveTerminal(t, k, run), "tool", "1", "1")
		if len(s.answers) != 0 {
			t.Fatal("resolved interaction received an automatic answer")
		}
	})
	t.Run("maximum duration remains armed", func(t *testing.T) {
		t.Parallel()
		k, run, s := watchdogFixture(t, &pb.RunSpec{IdleTimeoutSeconds: 1, MaxDurationSeconds: 1}, nil)
		s.events <- interactionRecord(requested, &pb.InteractionRequest{RequestId: "pending"})
		result := waitWaveTerminal(t, k, run)
		if result.GetFailure().GetCode() != pb.FailureCode_FAILURE_CODE_TIMEOUT {
			t.Fatalf("pending interaction suppressed maximum duration: %v", result)
		}
	})
}

func TestInteractionWatchdogTTL(t *testing.T) {
	t.Run("request seconds override supplied timestamp and run default", func(t *testing.T) {
		t.Parallel()
		k, run, s := watchdogFixture(t, &pb.RunSpec{InteractionTimeoutSeconds: 5}, nil)
		past := timestamppb.New(time.Now().Add(-time.Minute))
		s.events <- interactionRecord(requested, &pb.InteractionRequest{
			RequestId: "abort", TimeoutSeconds: 1, ExpiresAt: past, TimeoutAction: "ABORT_RUN",
		})
		request := waitWaveRecord(t, k, run, func(r *pb.RecordEnvelope) bool { return r.GetControlEvent().GetKind() == requested }).GetControlEvent().GetInteraction()
		if request.GetTimeoutSeconds() != 1 || !request.GetExpiresAt().AsTime().After(past.AsTime()) {
			t.Fatalf("incorrect deadline in WAL: %v", request)
		}
		got := waitWaveTerminal(t, k, run)
		if got.GetFailure().GetCode() != interactionTimeout || got.GetFailure().GetDetails()["request_id"] != "abort" || len(s.answers) != 0 {
			t.Fatalf("abort_run outcome: %v", got)
		}
	})
	t.Run("absolute deadline drives a single auto denial without driver echo", func(t *testing.T) {
		t.Parallel()
		k, run, s := watchdogFixture(t, &pb.RunSpec{IdleTimeoutSeconds: 1, InteractionTimeoutSeconds: 8}, nil)
		expires := timestamppb.New(time.Now().Add(450 * time.Millisecond))
		s.events <- interactionRecord(requested, &pb.InteractionRequest{RequestId: "deny", ExpiresAt: expires})
		s.events <- interactionRecord(requested, &pb.InteractionRequest{RequestId: "deny", TimeoutSeconds: 7})
		request := waitWaveRecord(t, k, run, func(r *pb.RecordEnvelope) bool { return r.GetSeq() == 2 }).GetControlEvent().GetInteraction()
		if !proto.Equal(request.GetExpiresAt(), expires) || request.GetTimeoutSeconds() != 1 {
			t.Fatalf("deadline changed on duplicate request: %v", request)
		}
		answer := waitWaveRecord(t, k, run, func(r *pb.RecordEnvelope) bool {
			return r.GetControlEvent().GetKind() == resolved
		}).GetControlEvent()
		select {
		case command := <-s.answers:
			if command.GetRequestId() != "deny" || command.GetApproved() || !strings.Contains(command.GetAnswerText(), "timed out") {
				t.Fatalf("auto denial: %v", command)
			}
		default:
			t.Fatal("auto denial did not reach driver")
		}
		if answer.GetSender().GetActorId() != "system:interaction-timeout" || answer.GetSender().GetKind() != "system" {
			t.Fatalf("auto denial missing system WAL receipt: %v", answer)
		}
		requireIdleFailure(t, waitWaveTerminal(t, k, run), "active", "1", "0")
		if len(s.answers) != 0 {
			t.Fatal("duplicate automatic answer")
		}
	})
	t.Run("rejected auto denial fails the run", func(t *testing.T) {
		t.Parallel()
		k, run, s := watchdogFixture(t, &pb.RunSpec{InteractionTimeoutSeconds: 1}, errors.New("driver rejected"))
		s.events <- interactionRecord(requested, &pb.InteractionRequest{RequestId: "reject"})
		got := waitWaveTerminal(t, k, run)
		if got.GetFailure().GetCode() != interactionTimeout || got.GetFailure().GetDetails()["request_id"] != "reject" || len(s.answers) != 1 {
			t.Fatalf("rejected denial outcome: %v", got)
		}
	})
	t.Run("manual answer cancels timeout even without a driver echo", func(t *testing.T) {
		t.Parallel()
		k, run, s := watchdogFixture(t, &pb.RunSpec{InteractionTimeoutSeconds: 1}, nil)
		s.events <- interactionRecord(requested, &pb.InteractionRequest{RequestId: "manual"})
		waitWaveRecord(t, k, run, func(r *pb.RecordEnvelope) bool { return r.GetControlEvent().GetKind() == requested })
		got, err := k.AnswerInteraction(t.Context(), run.GetRunId(), "answer", nil, &pb.AnswerInteractionCommand{RequestId: "manual", Approved: true})
		if err != nil || !got.GetAccepted() {
			t.Fatalf("manual answer: %v, %v", got, err)
		}
		requireWaveRunning(t, k, run, 1200*time.Millisecond)
		if len(s.answers) != 1 {
			t.Fatalf("manual answer did not cancel expiry: %d", len(s.answers))
		}
	})
}

func TestWatchdogGuardrailDefaultsAndLimits(t *testing.T) {
	specs := make(chan *pb.RunSpec, 3)
	k, _ := hybridFixture(t, &hybridDriver{open: func(req spi.OpenRequest, _ *hybridSession) { specs <- req.Spec }}, nil)
	policy := &pb.PolicyGuardrails{
		MaxIdleTimeoutSeconds: 8, DefaultIdleTimeoutSeconds: 12, DefaultToolIdleTimeoutSeconds: 17,
		MaxInteractionTimeoutSeconds: 15, DefaultInteractionTimeoutSeconds: 20,
	}
	if err := k.ApplyCapabilityBundle(t.Context(), &pb.CapabilityBundle{Policy: policy}); err != nil {
		t.Fatal(err)
	}
	for _, spec := range []*pb.RunSpec{
		{IdleTimeoutSeconds: -1}, {ToolIdleTimeoutSeconds: -1}, {InteractionTimeoutSeconds: -1},
		{IdleTimeoutSeconds: 9}, {InteractionTimeoutSeconds: 16},
	} {
		spec.RuntimeId = "fake"
		_, err := k.StartRun(t.Context(), spec, 0)
		requirePolicyRejected(t, err)
	}
	for _, test := range []struct {
		spec *pb.RunSpec
		want [3]int32
	}{
		{&pb.RunSpec{}, [3]int32{8, 17, 15}},
		{&pb.RunSpec{IdleTimeoutSeconds: 2, ToolIdleTimeoutSeconds: 4, InteractionTimeoutSeconds: 6}, [3]int32{2, 4, 6}},
	} {
		test.spec.RuntimeId = "fake"
		if _, err := k.StartRun(t.Context(), test.spec, 0); err != nil {
			t.Fatal(err)
		}
		got := <-specs
		if timeouts := [3]int32{got.GetIdleTimeoutSeconds(), got.GetToolIdleTimeoutSeconds(), got.GetInteractionTimeoutSeconds()}; timeouts != test.want {
			t.Fatalf("timeouts %v, want %v", timeouts, test.want)
		}
	}
}
