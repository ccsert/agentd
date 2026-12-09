package claude

import (
	"fmt"
	"strings"
	"testing"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestClaudeAuthRetriesCloseSession(t *testing.T) {
	s := openFake(t, "auth-retry", &pb.RunSpec{Prompt: "initial", InputId: "input-1"}, nil, "")
	turns := 0
	for {
		event := nextRecord(t, s).GetControlEvent()
		switch event.GetKind() {
		case pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED:
			turns++
			if event.GetInputId() != "input-1" {
				t.Fatalf("unexpected turn identity: %v", event)
			}
		case pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL:
			if turns != 1 || !expectedCleanup(event.GetCleanupState()) {
				t.Fatalf("turn count %d, terminal %v", turns, event)
			}
		default:
			continue
		}
		f := event.GetFailure()
		if event.GetRunState() != pb.RunState_RUN_STATE_FAILED || f.GetCode() != pb.FailureCode_FAILURE_CODE_AUTH_EXPIRED ||
			f.GetHttpStatus() != 401 || f.GetErrorType() != "authentication_error" || f.GetRetryable() {
			t.Fatalf("unexpected auth event: %v", event)
		}
		if event.GetKind() == pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL {
			break
		}
	}
	if event := nextRecord(t, s).GetControlEvent(); event.GetKind() != pb.ControlEventKind_CONTROL_EVENT_KIND_SESSION_CLOSED {
		t.Fatalf("expected session closed, got %v", event)
	}
}

func TestClaudeBudgetResultHasCleanMessage(t *testing.T) {
	s := openFake(t, "budget-result", &pb.RunSpec{Prompt: "initial"}, nil, "")
	f := waitControl(t, s, pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED).GetFailure()
	if f.GetCode() != pb.FailureCode_FAILURE_CODE_BUDGET_EXCEEDED || f.GetHttpStatus() != 402 || f.GetRetryable() ||
		f.GetMessage() != "API Error: 402 budget exceeded" || strings.Contains(f.GetEvidence(), "success") {
		t.Fatalf("unexpected budget failure: %v", f)
	}
}

func TestClaudeTransientRetriesKeepSessionUsable(t *testing.T) {
	s := openFake(t, "rate-recovery", &pb.RunSpec{Prompt: "initial"}, nil, "")
	checkTurn := func() {
		ended := waitControl(t, s, pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED)
		if ended.GetRunState() != pb.RunState_RUN_STATE_SUCCEEDED || ended.GetFailure() != nil {
			t.Fatalf("unexpected turn result: %v", ended)
		}
	}
	checkTurn()
	status(t, s, pb.DeliveryMode_DELIVERY_MODE_UNSPECIFIED, "follow-up", pb.DeliveryStatus_DELIVERY_STATUS_STARTED)
	checkTurn()
}

func TestClaudeUpstreamFrames(t *testing.T) {
	for _, tc := range []struct {
		status int
		kind   string
		code   pb.FailureCode
	}{
		{401, "authentication_error", pb.FailureCode_FAILURE_CODE_AUTH_EXPIRED},
		{402, "budget_exceeded", pb.FailureCode_FAILURE_CODE_BUDGET_EXCEEDED},
		{403, "permission_error", pb.FailureCode_FAILURE_CODE_POLICY_REJECTED},
		{429, "rate_limit_error", pb.FailureCode_FAILURE_CODE_RATE_LIMITED},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			for _, separate := range []bool{false, true} {
				s := &session{events: make(chan *pb.RecordEnvelope, 16)}
				details := fmt.Sprintf(`{"type":%q,"status":%d,"request_id":"req-claude","retry_after":7}`, tc.kind, tc.status)
				result := fmt.Sprintf(`{"type":"result","is_error":true,"error":%s}`, details)
				if separate {
					if err := s.handleFrame([]byte(fmt.Sprintf(`{"type":"error","error":%s}`, details)), false); err != nil {
						t.Fatal(err)
					}
					result = `{"type":"result","is_error":true}`
				}
				if err := s.handleFrame([]byte(result), false); err != nil {
					t.Fatal(err)
				}
				failure := s.lastFailure
				if failure.GetCode() != tc.code || failure.GetHttpStatus() != int32(tc.status) || failure.GetErrorType() != tc.kind ||
					failure.GetRetryable() != (tc.status == 429) || failure.GetRetryAfterSeconds() != 7 || failure.GetUpstreamRequestId() != "req-claude" {
					t.Fatalf("unexpected failure: %v", failure)
				}
			}
		})
	}
}

func TestClaudeReportedResultUsage(t *testing.T) {
	s := &session{events: make(chan *pb.RecordEnvelope, 16), providerID: "fixture-provider", modelID: "fixture-model"}
	for _, frame := range []string{
		`{"type":"result","subtype":"success","usage":{}}`,
		`{"type":"result","subtype":"success","usage":{"input_tokens":0,"reasoning_tokens":3},"modelUsage":{"fixture-model":{"inputTokens":99,"contextWindow":8000,"contextUsedTokens":75,"maxOutputTokens":4096},"helper":{"inputTokens":15,"contextWindow":4096,"contextUsedTokens":55}}}`,
	} {
		if err := s.handleFrame([]byte(frame), false); err != nil {
			t.Fatal(err)
		}
	}
	seen := 0
	for len(s.events) > 0 {
		if usage := (<-s.events).GetControlEvent().GetUsage(); usage != nil {
			seen++
			if usage.GetSource() != pb.UsageSource_USAGE_SOURCE_RUNTIME_REPORTED || usage.GetScope() != pb.UsageScope_USAGE_SCOPE_CUMULATIVE ||
				!usage.GetComplete() || usage.GetInputTokens() != 0 || usage.GetModelId() != "fixture-model" ||
				usage.GetProviderId() != "fixture-provider" || usage.GetReasoningTokens() != 3 ||
				usage.GetContextWindowTokens() != 8000 || usage.GetContextUsedTokens() != 75 {
				t.Fatalf("unexpected result usage: %v", usage)
			}
		}
	}
	if seen != 1 {
		t.Fatalf("reported %d usage events, want 1", seen)
	}
}
