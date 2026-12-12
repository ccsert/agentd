package core_test

import (
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestSecretInteractionHostOnly(t *testing.T) {
	for _, mode := range []string{"echo", "no echo"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			var session *hybridSession
			k, st := hybridFixture(t, &hybridDriver{mode: mode, open: func(_ spi.OpenRequest, s *hybridSession) { session = s }}, nil)
			k.RegisterGlobalSecrets("secr")
			var seen atomic.Int32
			k.WithLifecycleHooks(lifecycleHook{name: "answer", points: []pb.HookPoint{pb.HookPoint_HOOK_POINT_EVALUATE_INTERACTION},
				interaction: func(r *pb.EvaluateInteractionRequest) (*pb.EvaluateInteractionResponse, error) {
					seen.Add(1)
					if r.GetRequest().GetRequestId() != "ordinary" {
						t.Error("sensitive request reached an automatic answer hook")
					}
					return &pb.EvaluateInteractionResponse{Action: pb.InteractionHookAction_INTERACTION_HOOK_ACTION_AUTO_ANSWER, Answer: &pb.AnswerInteractionCommand{AnswerText: "automatic"}}, nil
				}})
			run, err := k.StartRun(ctx, &pb.RunSpec{RuntimeId: "fake", RunId: "secret-run", InteractionTimeoutSeconds: 60}, 0)
			if err != nil {
				t.Fatal(err)
			}
			session.events <- interactionRecord(requested, &pb.InteractionRequest{RequestId: "private", Kind: "secret", AllowFreeText: true})
			session.events <- interactionRecord(requested, &pb.InteractionRequest{RequestId: "ordinary", Kind: "question"})
			waitWaveRecord(t, k, run, func(rec *pb.RecordEnvelope) bool {
				event := rec.GetControlEvent()
				return event.GetKind() == resolved && event.GetInteraction().GetRequestId() == "ordinary"
			})
			state, err := k.GetRun(ctx, run.GetRunId())
			if err != nil || len(state.GetPendingInteractions()) != 1 || state.GetState() != pb.RunState_RUN_STATE_WAITING_INTERACTION {
				t.Fatalf("expected exactly one pending interaction: %v", err)
			}
			if req := state.GetPendingInteractions()[0]; req.GetKind() != "secret" || req.GetRequestId() != "private" || req.GetExpiresAt() == nil {
				t.Fatal("missing secret classification or deadline")
			}
			const pin, choice = "x!3z", "opt-X"
			result, err := k.AnswerInteraction(ctx, run.GetRunId(), "manual", nil, &pb.AnswerInteractionCommand{
				RequestId: "private", AnswerText: pin, SelectedOptions: []string{choice},
			})
			if err != nil || !result.GetAccepted() {
				t.Fatal("manual secret answer failed")
			}
			session.events <- semantic(text, "echo "+pin+" "+choice)
			waitWaveRecord(t, k, run, func(rec *pb.RecordEnvelope) bool { return rec.GetSemanticEvent().GetKind() == text })
			if err := k.Shutdown(ctx); err != nil {
				t.Fatal(err)
			}
			records, err := st.ListRecordsAfter(ctx, run.GetStreamId(), 0, 50)
			if err != nil {
				t.Fatal(err)
			}
			var receipts int
			for _, rec := range records {
				if strings.Contains(rec.String(), pin) || strings.Contains(rec.String(), choice) {
					t.Fatal("secret answer in WAL")
				}
				event := rec.GetControlEvent()
				if event.GetKind() == resolved && event.GetInteraction().GetRequestId() == "private" {
					receipts++
					if event.GetInteraction().GetKind() != "secret" || len(event.GetInteraction().GetOptions()) != 0 || !rec.GetRedacted() {
						t.Fatal("expected a redacted secret receipt")
					}
				}
			}
			if receipts != 1 || seen.Load() != 1 || session.answerCalls.Load() != 2 {
				t.Fatal("unexpected number of receipts, hook calls or answers")
			}
		})
	}
}

func TestSecretInteractionTimeoutDeclines(t *testing.T) {
	k, run, s := watchdogFixture(t, &pb.RunSpec{}, nil)
	s.events <- interactionRecord(requested, &pb.InteractionRequest{RequestId: "expiring", Kind: "secret", ExpiresAt: timestamppb.New(time.Now().Add(-time.Second))})
	event := waitWaveRecord(t, k, run, func(rec *pb.RecordEnvelope) bool { return rec.GetControlEvent().GetKind() == resolved }).GetControlEvent()
	if event.GetInteraction().GetKind() != "secret" || event.GetSender().GetKind() != "system" || len(s.answers) != 1 {
		t.Fatal("expected one secret timeout receipt")
	}
	if answer := <-s.answers; answer.GetApproved() || answer.GetAnswerText() != "" || len(answer.GetSelectedOptions()) != 0 {
		t.Fatal("expired secret interaction received a value")
	}
}

func TestSecretInteractionShortAnswerKeepsRequestID(t *testing.T) {
	k, run, s := watchdogFixture(t, &pb.RunSpec{}, nil)
	s.events <- interactionRecord(requested, &pb.InteractionRequest{RequestId: "71:1", Kind: "secret"})
	waitWaveRecord(t, k, run, func(rec *pb.RecordEnvelope) bool { return rec.GetControlEvent().GetKind() == requested })
	res, err := k.AnswerInteraction(t.Context(), run.GetRunId(), "manual", nil, &pb.AnswerInteractionCommand{RequestId: "71:1", AnswerText: "1"})
	if err != nil || !res.GetAccepted() {
		t.Fatal("failed to submit a short answer")
	}
	receipt := waitWaveRecord(t, k, run, func(rec *pb.RecordEnvelope) bool { return rec.GetControlEvent().GetKind() == resolved }).GetControlEvent()
	if receipt.GetInteraction().GetRequestId() != "71:1" || receipt.GetMessage() != "" {
		t.Fatal("short answer changed the public request ID or exposed its value")
	}
	state, err := k.GetRun(t.Context(), run.GetRunId())
	if err != nil || len(state.GetPendingInteractions()) != 0 || state.GetState() != running {
		t.Fatal("answered question remained pending")
	}
}
