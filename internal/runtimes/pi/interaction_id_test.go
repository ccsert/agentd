package pi

import (
	"context"
	"testing"
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestPiReusedInteractionIDs(t *testing.T) {
	s := &session{
		managedReady: true, recording: true, busy: true, policy: managedPolicy{Questions: "host"},
		pending: make(map[string]*pendingInteraction), nativeDialogs: make(map[string]string),
		writes: make(chan request), events: make(chan *pb.RecordEnvelope, 8),
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	wire := make(chan request, 4)
	go func() {
		for {
			select {
			case req := <-s.writes:
				wire <- req
				req.written <- nil
			case <-ctx.Done():
				return
			}
		}
	}()
	previous := ""
	for i, turn := range []string{"first", "second"} {
		s.turnID = turn
		for range 2 {
			s.receiveUI(frame{ID: "same", Method: "confirm"})
		}
		id := nextTestInteraction(t, ctx, s).GetRequestId()
		if id == "" || len(s.events) != 0 {
			t.Fatal("empty request ID or duplicate notification")
		}
		if i != 0 && s.AnswerInteraction(ctx, &pb.AnswerInteractionCommand{RequestId: previous, Approved: true}) == nil {
			t.Fatal("stale answer reached the new Pi dialog")
		}
		if err := s.AnswerInteraction(ctx, &pb.AnswerInteractionCommand{RequestId: id}); err != nil {
			t.Fatal(err)
		}
		reply := <-wire
		if reply.ID != "same" || reply.Confirmed == nil || *reply.Confirmed || len(wire) != 0 {
			t.Fatalf("wrong Pi reply: %+v", reply)
		}
		if len(s.events) != 1 {
			t.Fatal("missing or duplicate Pi resolution")
		}
		if ev := (<-s.events).GetControlEvent(); ev.GetKind() != pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_RESOLVED ||
			ev.GetInteraction().GetRequestId() != id {
			t.Fatalf("wrong resolution for %q: %v", id, ev)
		}
		s.finishInteractions("end of turn")
		previous = id
	}
}
