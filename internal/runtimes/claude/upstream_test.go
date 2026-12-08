package claude

import (
	"fmt"
	"testing"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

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
	s := &session{events: make(chan *pb.RecordEnvelope, 16), providerID: "fixture-provider"}
	for _, frame := range []string{
		`{"type":"result","subtype":"success","usage":{}}`,
		`{"type":"result","subtype":"success","usage":{"input_tokens":0,"reasoning_tokens":3},"modelUsage":{"fixture-model":{"inputTokens":99,"contextWindow":8000,"contextUsedTokens":75}}}`,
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
