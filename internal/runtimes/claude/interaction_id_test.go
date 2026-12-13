package claude

import (
	"encoding/json"
	"os"
	"testing"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestClaudeReusedInteractionIDs(t *testing.T) {
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	defer w.Close()
	s := &session{hostMode: true, stdin: w, stopping: make(chan struct{}), active: &input{},
		interactions: make(map[string]pendingInteraction), events: make(chan *pb.RecordEnvelope, 32)}
	decoder := json.NewDecoder(r)
	var previous string
	for i := range 2 {
		for range 2 {
			if err := s.handleFrame([]byte(approvalFrame), false); err != nil {
				t.Fatal(err)
			}
		}
		var id string
		for len(s.events) > 0 {
			if ev := (<-s.events).GetControlEvent(); ev.GetKind() == pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED {
				if id != "" {
					t.Fatal("duplicate frame created two approvals")
				}
				id = ev.GetInteraction().GetRequestId()
			}
		}
		if id == "" || i == 0 && id != "approval-1" {
			t.Fatalf("unexpected host ID %q", id)
		}
		if i != 0 && s.AnswerInteraction(t.Context(), &pb.AnswerInteractionCommand{RequestId: previous, Approved: true}) == nil {
			t.Fatal("accepted a stale approval for a reused request ID")
		}
		if err := s.AnswerInteraction(t.Context(), &pb.AnswerInteractionCommand{RequestId: id}); err != nil {
			t.Fatal(err)
		}
		var response wireResponse
		if err := decoder.Decode(&response); err != nil || response.Response.RequestID != "approval-1" ||
			response.Response.Payload == nil || response.Response.Payload.Behavior != "deny" {
			t.Fatalf("incorrect native response: %v, %v", response, err)
		}
		if len(s.events) != 1 {
			t.Fatal("missing or duplicate Claude resolution")
		}
		if ev := (<-s.events).GetControlEvent(); ev.GetKind() != pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_RESOLVED ||
			ev.GetInteraction().GetRequestId() != id {
			t.Fatalf("wrong resolution for %q: %v", id, ev)
		}
		previous = id
	}
	if len(s.interactions) != 0 || len(s.wireByHost) != 0 {
		t.Fatal("resolved Claude requests still mapped")
	}
}
