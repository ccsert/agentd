package core_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type approvalWorker struct {
	lifecycleHook
	evaluate func(context.Context, *pb.InteractionRequest) (*pb.EvaluateInteractionResponse, error)
}

func (a approvalWorker) EvaluateInteraction(ctx context.Context, r *pb.EvaluateInteractionRequest) (*pb.EvaluateInteractionResponse, error) {
	return a.evaluate(ctx, r.GetRequest())
}
func evaluationHook(fn func(context.Context, *pb.InteractionRequest) (*pb.EvaluateInteractionResponse, error)) approvalWorker {
	return approvalWorker{lifecycleHook: lifecycleHook{name: "test-evaluator", points: []pb.HookPoint{pb.HookPoint_HOOK_POINT_EVALUATE_INTERACTION}, timeout: 10 * time.Second}, evaluate: fn}
}
func approveFixture() *pb.EvaluateInteractionResponse {
	return &pb.EvaluateInteractionResponse{Action: pb.InteractionHookAction_INTERACTION_HOOK_ACTION_AUTO_ANSWER, Answer: &pb.AnswerInteractionCommand{Approved: true}}
}
func TestInteractionEvaluationDrainsBurst(t *testing.T) {
	k, run, s := watchdogFixture(t, &pb.RunSpec{}, nil)
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	t.Cleanup(unblock)
	started := make(chan string, 16)
	var active atomic.Int32
	k.WithLifecycleHooks(evaluationHook(func(ctx context.Context, r *pb.InteractionRequest) (*pb.EvaluateInteractionResponse, error) {
		if active.Add(1) > 4 {
			t.Error("too many concurrent evaluations")
		}
		defer active.Add(-1)
		started <- r.RequestId
		select {
		case <-release:
			return approveFixture(), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}))
	send := func(id string) {
		s.events <- interactionRecord(requested, &pb.InteractionRequest{RequestId: id, Kind: "approval"})
	}
	for i := range 4 {
		send(fmt.Sprintf("active-%d", i))
	}
	for range 4 {
		select {
		case <-started:
		case <-time.After(3 * time.Second):
			t.Fatal("initial workers not running")
		}
	}
	send("waiting")
	send("waiting")
	send("manual")
	send("native")
	s.events <- interactionRecord(resolved, &pb.InteractionRequest{RequestId: "native"})
	s.events <- interactionRecord(requested, &pb.InteractionRequest{RequestId: "private", Kind: spi.InteractionKindSecret})
	s.events <- interactionRecord(requested, &pb.InteractionRequest{RequestId: "expired", Kind: "approval", ExpiresAt: timestamppb.New(time.Now().Add(-time.Second))})
	send("last")
	s.events <- semantic(text, "ready")
	waitForAssistantText(t, k, run.StreamId, "ready")
	res, err := k.AnswerInteraction(t.Context(), run.RunId, "manual", nil, &pb.AnswerInteractionCommand{RequestId: "manual"})
	if err != nil || !res.GetAccepted() {
		t.Fatalf("manual answer blocked behind hooks: %v %v", res, err)
	}
	unblock()
	got := map[string]bool{}
	for range 8 {
		select {
		case a := <-s.answers:
			if _, seen := got[a.RequestId]; seen {
				t.Fatalf("duplicate answer for %s", a.RequestId)
			}
			got[a.RequestId] = a.Approved
		case <-time.After(2 * time.Second):
			t.Fatalf("lost evaluations after workers freed: %v", got)
		}
	}
	if !got["waiting"] || !got["last"] || got["manual"] || got["expired"] {
		t.Fatalf("wrong answers: %v", got)
	}
	if len(started) != 2 {
		t.Fatalf("queued hook calls=%d, want two live requests", len(started))
	}
	awaitHookCondition(t, func() bool {
		r, err := k.GetRun(t.Context(), run.RunId)
		return err == nil && len(r.PendingInteractions) == 1 && r.PendingInteractions[0].RequestId == "private"
	})
}

func TestInteractionReplayCannotReopenSettledRequest(t *testing.T) {
	k, run, s := watchdogFixture(t, &pb.RunSpec{}, nil)
	request := func() {
		s.events <- interactionRecord(requested, &pb.InteractionRequest{RequestId: "one", Kind: "approval"})
	}
	request()
	waitWaveRecord(t, k, run, func(r *pb.RecordEnvelope) bool { return r.GetControlEvent().GetKind() == requested })
	res, err := k.AnswerInteraction(t.Context(), run.RunId, "original", nil, &pb.AnswerInteractionCommand{RequestId: "one", Approved: true})
	if err != nil || !res.GetAccepted() {
		t.Fatalf("original answer: %v %v", res, err)
	}
	waitWaveRecord(t, k, run, func(r *pb.RecordEnvelope) bool { return r.GetControlEvent().GetKind() == resolved })
	s.events <- resolution("one", "late")
	s.events <- resolution("one", "duplicate")
	request()
	s.events <- semantic(text, "barrier")
	waitForAssistantText(t, k, run.StreamId, "barrier")
	state, err := k.GetRun(t.Context(), run.RunId)
	if err != nil || len(state.GetPendingInteractions()) != 0 {
		t.Errorf("replayed interaction became pending again: %v %v", state, err)
	}
	retry, err := k.AnswerInteraction(t.Context(), run.RunId, "late", nil, &pb.AnswerInteractionCommand{RequestId: "one", Approved: true})
	if err != nil || retry.GetAccepted() || len(s.answers) != 1 {
		t.Errorf("answered settled request twice: %v %v", retry, err)
	}
	var n int
	err = k.Subscribe(t.Context(), run.StreamId, 0, false, func(r *pb.RecordEnvelope) error {
		if r.GetControlEvent().GetKind() == resolved {
			n++
		}
		return nil
	})
	if err != nil || n != 1 {
		t.Fatalf("expected one resolution, got %d: %v", n, err)
	}
}

func TestInteractionResolutionCancelsActiveHook(t *testing.T) {
	k, run, s := watchdogFixture(t, &pb.RunSpec{}, nil)
	evaluating, stopped := make(chan struct{}), make(chan struct{})
	k.WithLifecycleHooks(evaluationHook(func(ctx context.Context, _ *pb.InteractionRequest) (*pb.EvaluateInteractionResponse, error) {
		close(evaluating)
		<-ctx.Done()
		close(stopped)
		return approveFixture(), nil
	}))
	s.events <- interactionRecord(requested, &pb.InteractionRequest{RequestId: "manual", Kind: "approval"})
	select {
	case <-evaluating:
	case <-time.After(2 * time.Second):
		t.Fatal("missing evaluation")
	}
	res, err := k.AnswerInteraction(t.Context(), run.RunId, "user", nil, &pb.AnswerInteractionCommand{RequestId: "manual"})
	if err != nil || !res.GetAccepted() {
		t.Fatalf("answer: %v %v", res, err)
	}
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("resolved request still occupying a worker")
	}
	if len(s.answers) != 1 || (<-s.answers).GetApproved() {
		t.Fatal("a stale hook overrode the manual decision")
	}
}

func TestInteractionQueueOverflowKeepsManualDecision(t *testing.T) {
	k, run, s := watchdogFixture(t, &pb.RunSpec{}, nil)
	gate := make(chan struct{})
	release := sync.OnceFunc(func() { close(gate) })
	t.Cleanup(release)
	var calls atomic.Int32
	k.WithLifecycleHooks(evaluationHook(func(ctx context.Context, req *pb.InteractionRequest) (*pb.EvaluateInteractionResponse, error) {
		calls.Add(1)
		if req.RequestId == "overflow" {
			t.Error("overflow unexpectedly evaluated")
		}
		select {
		case <-gate:
			return &pb.EvaluateInteractionResponse{}, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}))
	for i := range 68 {
		s.events <- interactionRecord(requested, &pb.InteractionRequest{RequestId: fmt.Sprintf("question-%d", i), Kind: "approval"})
	}
	s.events <- interactionRecord(requested, &pb.InteractionRequest{RequestId: "overflow", Kind: "approval"})
	s.events <- semantic(text, "queue-full")
	waitForAssistantText(t, k, run.StreamId, "queue-full")
	awaitHookCondition(t, func() bool { return calls.Load() == 4 })
	res, err := k.AnswerInteraction(t.Context(), run.RunId, "operator", nil, &pb.AnswerInteractionCommand{RequestId: "overflow"})
	if err != nil || !res.GetAccepted() {
		t.Fatalf("manual answer unavailable at capacity: %v %v", res, err)
	}
	release()
	awaitHookCondition(t, func() bool { return calls.Load() == 68 })
	if len(s.answers) != 1 || (<-s.answers).GetApproved() {
		t.Fatal("overflow changed manual response")
	}
}
