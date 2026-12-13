package codex

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"testing"
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestCodexReusedInteractionIDs(t *testing.T) {
	s, frame := codexApprovalFrames(t)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	wire := make(chan []byte, 16)
	go func() {
		for {
			select {
			case w := <-s.writes:
				wire <- w.data
				w.done <- nil
			case <-ctx.Done():
				return
			}
		}
	}()
	ids := func(kind pb.ControlEventKind) []string {
		var got []string
		for len(s.events) > 0 {
			if ev := (<-s.events).GetControlEvent(); ev.GetKind() == kind {
				got = append(got, ev.GetInteraction().GetRequestId())
			}
		}
		return got
	}
	var previous []string
	for i := range 2 {
		prompt := fmt.Sprintf(`{"id":71,"method":"item/tool/requestUserInput","params":{"threadId":"root","turnId":"t%d","questions":[{"id":"one"},{"id":"two"}]}}`, i)
		frame(prompt)
		frame(prompt) // retransmission while both questions are unanswered
		current := ids(pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED)
		if len(current) != 2 || current[0] == current[1] || current[0] == "" || current[1] == "" {
			t.Fatalf("invalid question IDs %v", current)
		}
		if i == 0 && !slices.Equal(current, []string{"71:1", "71:2"}) {
			t.Fatalf("first IDs changed: %v", current)
		}
		for _, id := range previous {
			if err := s.AnswerInteraction(ctx, &pb.AnswerInteractionCommand{RequestId: id, AnswerText: "stale"}); err == nil {
				t.Fatalf("answered a new question using old host ID %q", id)
			}
		}
		for j, id := range current {
			if err := s.AnswerInteraction(ctx, &pb.AnswerInteractionCommand{RequestId: id, AnswerText: fmt.Sprintf("answer-%d", j)}); err != nil {
				t.Fatal(err)
			}
		}
		if len(wire) != 1 {
			t.Fatalf("expected exactly one native response, got %d", len(wire))
		}
		var reply struct {
			ID     json.RawMessage
			Result struct{ Answers map[string]questionAnswer }
		}
		if err := json.Unmarshal(<-wire, &reply); err != nil || string(reply.ID) != "71" ||
			!slices.Equal(reply.Result.Answers["one"].Answers, []string{"answer-0"}) ||
			!slices.Equal(reply.Result.Answers["two"].Answers, []string{"answer-1"}) {
			t.Fatalf("incorrect native response %v: %v", reply, err)
		}
		if got := ids(pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_RESOLVED); !slices.Equal(got, current) {
			t.Fatalf("resolution IDs %v, want %v", got, current)
		}
		frame(fmt.Sprintf(`{"method":"turn/completed","params":{"threadId":"root","turn":{"id":"t%d","status":"completed"}}}`, i))
		previous = current
	}

	// A native approval can collide with a prior question suffix, then
	// immediately reuse the same wire ID again within this turn.
	old := "71:1"
	for range 2 {
		frame(`{"id":"71:1","method":"item/fileChange/requestApproval","params":{"threadId":"root","turnId":"t2"}}`)
		current := ids(pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED)
		if len(current) != 1 || current[0] == "" || current[0] == "71:1" {
			t.Fatalf("approval reused a question ID: %v", current)
		}
		if err := s.AnswerInteraction(ctx, &pb.AnswerInteractionCommand{RequestId: old, Approved: true}); err == nil {
			t.Fatal("accepted a stale approval")
		}
		if err := s.AnswerInteraction(ctx, &pb.AnswerInteractionCommand{RequestId: current[0]}); err != nil {
			t.Fatal(err)
		}
		var reply struct {
			ID     string
			Result struct{ Decision string }
		}
		if len(wire) != 1 || json.Unmarshal(<-wire, &reply) != nil || reply.ID != "71:1" || reply.Result.Decision != "decline" {
			t.Fatalf("wrong native approval response: %v", reply)
		}
		if got := ids(pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_RESOLVED); !slices.Equal(got, current) {
			t.Fatalf("resolution IDs %v, want %v", got, current)
		}
		old = current[0]
	}
}
