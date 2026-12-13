package codex

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func codexApprovalFrames(t *testing.T) (*session, func(string)) {
	t.Helper()
	s := newSession(spi.OpenRequest{Spec: &pb.RunSpec{ApprovalMode: "ask"}})
	s.nativeID = "root"
	frame := func(raw string) {
		t.Helper()
		if !s.handleFrame([]byte(raw), len(raw)) {
			t.Fatalf("failed to process %s", raw)
		}
	}
	return s, frame
}

func TestCodexLateResolutionAfterRequestIDReuse(t *testing.T) {
	s, frame := codexApprovalFrames(t)
	frame(`{"id":"x","method":"item/fileChange/requestApproval","params":{"threadId":"a","turnId":"first"}}`)
	frame(`{"method":"turn/completed","params":{"threadId":"a","turn":{"id":"first","status":"interrupted"}}}`)
	frame(`{"id":"x","method":"item/fileChange/requestApproval","params":{"threadId":"b","turnId":"next","itemId":"check","agentPath":["child-b"]}}`)
	for _, stale := range []string{`"threadId":"a"`, `"turnId":"first"`, `"itemId":"other"`, `"agentPath":["child-a"]`} {
		frame(`{"method":"serverRequest/resolved","params":{"requestId":"x",` + stale + `}}`)
		if s.interactions[`"x"`] == nil {
			t.Fatalf("stale resolution %s cleared a reused request ID", stale)
		}
	}
	// A link learned later can change the derived path, not the native owner.
	frame(`{"method":"thread/started","params":{"thread":{"id":"b","parentThreadId":"root"}}}`)
	frame(`{"method":"serverRequest/resolved","params":{"requestId":"x","threadId":"b","turnId":"next"}}`)
	if len(s.interactions) != 0 {
		t.Fatal("matching resolution did not clear pending approval")
	}
	frame(`{"id":"x","method":"item/fileChange/requestApproval","params":{"threadId":"b","turnId":"last"}}`)
	frame(`{"method":"serverRequest/resolved","params":{"requestId":"x"}}`)
	if len(s.interactions) != 0 {
		t.Fatal("legacy resolution without location was ignored")
	}
}

func TestCodexTurnEndScopesPendingInteractions(t *testing.T) {
	s, frame := codexApprovalFrames(t)
	frame(`{"id":"child","method":"item/fileChange/requestApproval","params":{"threadId":"child","turnId":"turn-0"}}`)
	frame(`{"id":"other","method":"item/fileChange/requestApproval","params":{"threadId":"root","turnId":"other"}}`)
	// Repeated cancellations should never exhaust the pending-request budget.
	for i := range maxQueue + 1 {
		frame(fmt.Sprintf(`{"id":%d,"method":"item/commandExecution/requestApproval","params":{"threadId":"root","turnId":"turn-%d"}}`, i, i))
		frame(fmt.Sprintf(`{"method":"turn/completed","params":{"threadId":"root","turn":{"id":"turn-%d","status":"interrupted"}}}`, i))
		if len(s.interactions) != 2 || s.interactions[`"child"`] == nil || s.interactions[`"other"`] == nil {
			t.Fatalf("turn %d affected a different thread/turn or left a stale request, got %d pending", i, len(s.interactions))
		}
		for len(s.events) > 0 {
			<-s.events
		}
	}
}

func TestCodexInterruptedTurnClearsHostApprovals(t *testing.T) {
	s := openFake(t, fakeDriver(t, "approval-interrupt"), &pb.RunSpec{Prompt: "first", ApprovalMode: "ask"}, nil)
	r := &eventReader{t: t, ch: s.Events()}
	first := r.control(pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED, "turn-1")
	if err := s.Abort(t.Context(), "cancel pending approval"); err != nil {
		t.Fatal(err)
	}
	ended := r.control(pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, "turn-1")
	if ended.GetControlEvent().GetRunState() != pb.RunState_RUN_STATE_CANCELLED {
		t.Fatalf("expected interrupted first turn, got %v", ended)
	}
	oldID := first.GetControlEvent().GetInteraction().GetRequestId()
	if err := s.AnswerInteraction(t.Context(), &pb.AnswerInteractionCommand{RequestId: oldID}); err == nil {
		t.Fatalf("accepted stale answer for %q after turn/completed(interrupted)", oldID)
	}
	deliver(t, s, pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE, "next", pb.DeliveryStatus_DELIVERY_STATUS_STARTED)
	next := r.control(pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED, "turn-2")
	newID := next.GetControlEvent().GetInteraction().GetRequestId()
	if err := s.AnswerInteraction(t.Context(), &pb.AnswerInteractionCommand{RequestId: newID}); err != nil {
		t.Fatal(err)
	}
	if r.control(pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, "turn-2").GetControlEvent().GetRunState() != pb.RunState_RUN_STATE_SUCCEEDED {
		t.Fatal("replacement turn failed")
	}
	resolutions := make(map[string]int)
	for _, rec := range r.records {
		e := rec.GetControlEvent()
		if e.GetKind() != pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_RESOLVED {
			continue
		}
		id := e.GetInteraction().GetRequestId()
		resolutions[id]++
		if id == oldID && (rec.GetSeq() >= ended.GetSeq() || rec.GetTurnId() != "turn-1") {
			t.Fatal("stale approval leaked past the interrupted turn")
		}
	}
	if len(resolutions) != 2 || resolutions[oldID] != 1 || resolutions[newID] != 1 {
		t.Fatalf("expected one resolution per approval, got %v", resolutions)
	}
}

func TestCodexApprovalReviewerRouting(t *testing.T) {
	for _, tc := range []struct {
		scenario, native, model string
		fork                    bool
		refuse                  bool
	}{
		{scenario: "reviewer-start"},
		{scenario: "resume", native: "previous"},
		{scenario: "fork", native: "source", fork: true, model: "fork-model"},
		{scenario: "reviewer-mismatch", refuse: true},
		{scenario: "reviewer-missing", refuse: true},
	} {
		t.Run(tc.scenario, func(t *testing.T) {
			workdir := t.TempDir()
			t.Setenv("AGENTD_CODEX_TEST_CWD", workdir)
			t.Setenv("AGENTD_TEST_CODEX_REVIEWER", "user")
			s, err := fakeDriver(t, tc.scenario).OpenSession(t.Context(), spi.OpenRequest{
				ResolvedWorkdir: workdir,
				Spec:            &pb.RunSpec{ApprovalMode: "ask", NativeSessionHandle: tc.native, ForkSession: tc.fork, Model: tc.model},
			})
			if tc.refuse {
				var startup *spi.StartupError
				if s != nil || !errors.As(err, &startup) || startup.Code != pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION ||
					!strings.Contains(startup.Message, "approvalsReviewer=user") {
					t.Fatalf("unverified reviewer session=%v err=%v", s, err)
				}
				return
			}
			if err != nil || s == nil {
				t.Fatalf("verified reviewer session=%v err=%v", s, err)
			}
			closeSession(t, s)
		})
	}
}

func TestCodexVerifiesLockedMCPRegistration(t *testing.T) {
	for _, scenario := range []string{"mcp-verified", "mcp-collision", "mcp-unscoped", "mcp-other-environment", "mcp-plugin", "mcp-other-origin", "mcp-restricted"} {
		t.Run(scenario, func(t *testing.T) {
			server := &pb.McpServerSpec{
				Name: "fixture", Locked: true, Transport: "http", Endpoint: "http://127.0.0.1:1234/mcp",
			}
			if scenario == "mcp-restricted" {
				server.AllowedTools = []string{"ping"}
			}
			s := openFake(t, fakeDriver(t, scenario), &pb.RunSpec{ApprovalMode: "auto_safe",
				UserQuestionsMode: "unattended", McpServers: []*pb.McpServerSpec{server}}, nil).(*session)
			s.mu.Lock()
			scope := s.lockedMCP["fixture"]
			s.mu.Unlock()
			if (scope == threadMCPRegistration) != (scenario == "mcp-verified") {
				t.Fatalf("registration scope = %q", scope)
			}
		})
	}
}
