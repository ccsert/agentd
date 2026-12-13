package core_test

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// The fixture accepts any driver call, including invalid or duplicate calls.
// The kernel, rather than the behavior of a particular driver, must arbitrate.
func TestInteractionHasOneDecisionAcrossDistinctCommands(t *testing.T) {
	k, run, s := watchdogFixture(t, &pb.RunSpec{}, nil)
	ctx := t.Context()
	s.events <- interactionRecord(requested, &pb.InteractionRequest{RequestId: "decision", Kind: "approval"})
	waitWaveRecord(t, k, run, func(r *pb.RecordEnvelope) bool { return r.GetControlEvent().GetKind() == requested })
	var group sync.WaitGroup
	var accepted atomic.Int32
	for i := range 6 {
		group.Go(func() {
			id := fmt.Sprintf("actor-%d", i)
			user := &pb.ActorRef{ActorId: id, Kind: "human"}
			cmd := &pb.AnswerInteractionCommand{RequestId: "decision", Approved: i%2 == 0}
			res, err := k.AnswerInteraction(ctx, run.RunId, id, user, cmd)
			if err != nil {
				t.Error(err)
				return
			}
			if res.GetAccepted() {
				accepted.Add(1)
			} else if res.GetFailure() == nil {
				t.Error("missing rejection detail")
			}
			replay, err := k.AnswerInteraction(ctx, run.RunId, id, user, cmd)
			if err != nil || !proto.Equal(res, replay) {
				t.Errorf("retry changed result %v %v %v", res, replay, err)
			}
		})
	}
	group.Wait()
	if accepted.Load() != 1 || len(s.answers) != 1 {
		t.Fatalf("accepted %d commands with %d driver calls", accepted.Load(), len(s.answers))
	}
	rec := waitWaveRecord(t, k, run, func(r *pb.RecordEnvelope) bool { return r.GetControlEvent().GetKind() == resolved })
	e := rec.GetControlEvent()
	if e.GetCommandId() == "" || e.GetSender().GetActorId() != e.GetCommandId() {
		t.Fatalf("missing actor %v", e)
	}
}

func TestUnknownOrExpiredInteractionCannotReachDriver(t *testing.T) {
	k, run, s := watchdogFixture(t, &pb.RunSpec{}, nil)
	for i, id := range []string{"", "unknown"} {
		result, err := k.AnswerInteraction(t.Context(), run.RunId, fmt.Sprintf("missing-%d", i), nil, &pb.AnswerInteractionCommand{RequestId: id, Approved: true})
		if err != nil || result.GetAccepted() || len(s.answers) != 0 {
			t.Fatalf("unknown request accepted %v %v", result, err)
		}
	}
	s.events <- interactionRecord(requested, &pb.InteractionRequest{RequestId: "expired", Kind: "approval", ExpiresAt: timestamppb.New(time.Now().Add(-time.Second))})
	waitWaveRecord(t, k, run, func(r *pb.RecordEnvelope) bool { return r.GetControlEvent().GetKind() == requested })
	for _, kind := range []string{"human", "hook"} {
		result, err := k.AnswerInteraction(t.Context(), run.RunId, "expired-"+kind, &pb.ActorRef{Kind: kind}, &pb.AnswerInteractionCommand{RequestId: "expired", Approved: true})
		if err != nil || result.GetAccepted() {
			t.Fatalf("late %s response: %v %v", kind, result, err)
		}
	}
	e := waitWaveRecord(t, k, run, func(r *pb.RecordEnvelope) bool { return r.GetControlEvent().GetKind() == resolved }).GetControlEvent()
	if len(s.answers) != 1 || (<-s.answers).GetApproved() || e.GetSender().GetKind() != "system" {
		t.Fatalf("timeout recovery %v", e)
	}
}
