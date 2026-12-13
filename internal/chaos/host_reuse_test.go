package chaos_test

import (
	"context"
	"testing"
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
)

// The peer asks twice in one session using the same native request ID. Deny
// the first request, reconnect, then allow only the second request.
func TestHostReusedNativeApprovalID(t *testing.T) {
	for _, name := range []string{"claude", "codex", "pi"} {
		t.Run(name, func(t *testing.T) { testHostReusedID(t, name) })
	}
}

func testHostReusedID(t *testing.T, name string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	p, run := startHostRun(t, ctx, name+"-reuse", hostScenario{mode: "ask"})
	get := func() *pb.GetRunResponse {
		t.Helper()
		r, err := p.client.GetRun(ctx, chaosAuth(&pb.GetRunRequest{RunId: run.RunId}, p.token))
		if err != nil {
			t.Fatal(err)
		}
		return r.Msg
	}
	decision := func(id, command string, allow bool) *pb.AnswerInteractionRequest {
		return &pb.AnswerInteractionRequest{RunId: run.RunId, CommandId: command,
			Sender: &pb.ActorRef{Kind: "human", ActorId: "reviewer-" + command},
			Answer: &pb.AnswerInteractionCommand{RequestId: id, Approved: allow}}
	}
	send := func(answer *pb.AnswerInteractionRequest) *pb.CommandResult {
		t.Helper()
		r, err := p.client.AnswerInteraction(ctx, chaosAuth(proto.CloneOf(answer), p.token))
		if err != nil || r.Msg.GetResult() == nil {
			t.Fatalf("answer %s: %v", answer.CommandId, err)
		}
		return r.Msg.GetResult()
	}

	first := readHostRequest(t, ctx, p, run)
	a := first.GetControlEvent().GetInteraction()
	if name == "pi" {
		// Pi treats repeated IDs within an agent cycle as a retransmission.
		// Queue a follow-up before settling the first cycle to reuse its ID.
		r, err := p.client.DeliverInput(ctx, chaosAuth(&pb.DeliverInputRequest{
			RunId: run.RunId, CommandId: "follow-up", Input: &pb.DeliverInputCommand{
				InputId: "second-input", Content: "Second read", Mode: pb.DeliveryMode_DELIVERY_MODE_AFTER_TURN,
			}}, p.token))
		if err != nil || !r.Msg.GetResult().GetAccepted() || r.Msg.GetResult().GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_QUEUED_NATIVE {
			t.Fatalf("Pi did not queue second turn: %v, %v", r, err)
		}
	}
	firstAnswer := decision(a.GetRequestId(), "first", false)
	firstReceipt := answerHostConcurrently(t, ctx, p, firstAnswer)
	second := readHostRequestAfter(t, ctx, p, run, first.Seq)
	b := second.GetControlEvent().GetInteraction()
	if name == "pi" && (first.TurnId == "" || second.TurnId == "" || first.TurnId == second.TurnId) {
		t.Fatal("Pi did not start a separate follow-up turn")
	}
	if a.GetKind() != "approval" || b.GetKind() != "approval" || a.GetPrompt() == b.GetPrompt() || a.GetRequestId() == "" || b.GetRequestId() == "" {
		t.Fatalf("expected two distinct approval prompts: %v, %v", a, b)
	}
	if a.GetRequestId() == b.GetRequestId() {
		t.Errorf("different approvals exposed the same host ID %q", a.GetRequestId())
	}
	pending := get()
	if pending.State != pb.RunState_RUN_STATE_WAITING_INTERACTION || len(pending.PendingInteractions) != 1 ||
		pending.PendingInteractions[0].GetRequestId() != b.GetRequestId() || !pending.PendingInteractions[0].GetExpiresAt().IsValid() {
		t.Fatalf("wrong pending approval: %v", pending)
	}
	p.client = newHostClient(t, p)
	replay := readHostRecords(t, ctx, p, run, first.Seq-1)
	if len(replay) < 2 || !proto.Equal(replay[0], first) || second.Seq-first.Seq >= uint64(len(replay)) || !proto.Equal(replay[second.Seq-first.Seq], second) {
		t.Fatal("reconnect changed the original requests")
	}
	if !proto.Equal(send(firstAnswer), firstReceipt) {
		t.Fatal("first command lost its receipt while second was pending")
	}
	late := decision(a.GetRequestId(), "late", false)
	rejected := send(late)
	if rejected.GetAccepted() || rejected.GetFailure().GetCode() != pb.FailureCode_FAILURE_CODE_POLICY_REJECTED {
		t.Fatalf("late response to first request was not rejected: %v", rejected)
	}
	after := get()
	if after.State != pending.State || len(after.PendingInteractions) != 1 || !proto.Equal(after.PendingInteractions[0], pending.PendingInteractions[0]) {
		t.Fatalf("stale command changed the second request or deadline: %v", after)
	}
	secondAnswer := decision(b.GetRequestId(), "second", true)
	secondReceipt := answerHostConcurrently(t, ctx, p, secondAnswer)
	waitForChaos(t, "second approval completion", func(context.Context) bool {
		status := get()
		switch status.State {
		case pb.RunState_RUN_STATE_SUCCEEDED:
			if len(status.PendingInteractions) != 0 {
				t.Fatal("approval remained pending after settlement")
			}
			return true
		case pb.RunState_RUN_STATE_FAILED, pb.RunState_RUN_STATE_CANCELLED:
			t.Fatalf("unexpected terminal: %v", status)
		}
		return false
	})
	p.client = newHostClient(t, p)
	if !proto.Equal(send(firstAnswer), firstReceipt) || !proto.Equal(send(secondAnswer), secondReceipt) || !proto.Equal(send(late), rejected) {
		t.Fatal("command receipt changed after terminal replay")
	}
	records := readHostRecords(t, ctx, p, run, 0)
	wants := []*pb.AnswerInteractionRequest{firstAnswer, secondAnswer}
	var requested, resolved, terminal int
	var reply string
	for i, r := range records {
		if r.GetSeq() != uint64(i+1) || r.GetRunId() != run.RunId || r.GetStreamId() != run.StreamId {
			t.Fatalf("unexpected WAL identity at index %d", i)
		}
		if e := r.GetSemanticEvent(); e.GetKind() == pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA {
			reply += e.GetText()
		}
		e := r.GetControlEvent()
		switch e.GetKind() {
		case hostRequested:
			if requested >= 2 || requested != resolved || e.GetInteraction().GetRequestId() != wants[requested].Answer.RequestId {
				t.Fatalf("unexpected request at %d", r.Seq)
			}
			requested++
		case hostResolved:
			if resolved >= requested || e.GetInteraction().GetRequestId() != wants[resolved].Answer.RequestId ||
				e.GetCommandId() != wants[resolved].CommandId || !proto.Equal(e.GetSender(), wants[resolved].Sender) {
				t.Fatalf("duplicate or misattributed resolution: %v", e)
			}
			resolved++
		case pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL:
			terminal++
			if i != len(records)-1 || e.GetRunState() != pb.RunState_RUN_STATE_SUCCEEDED {
				t.Fatalf("invalid terminal at %d", r.Seq)
			}
		}
	}
	if requested != 2 || resolved != 2 || terminal != 1 || reply != "host-allowed" || get().GetLatestSeq() != uint64(len(records)) {
		t.Fatalf("replayed requests=%d resolved=%d terminal=%d reply=%q", requested, resolved, terminal, reply)
	}
}
