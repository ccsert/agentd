package cursor

import (
	"fmt"
	"strings"
	"testing"

	"agentd.dev/agentd/internal/runtimes"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestCursorUpstreamFailures(t *testing.T) {
	for _, tc := range []struct {
		status int
		kind   string
		code   pb.FailureCode
	}{
		{401, "authentication_error", pb.FailureCode_FAILURE_CODE_AUTH_EXPIRED},
		{402, "insufficient_quota", pb.FailureCode_FAILURE_CODE_BUDGET_EXCEEDED},
		{403, "permission_error", pb.FailureCode_FAILURE_CODE_POLICY_REJECTED},
		{429, "rate_limit_error", pb.FailureCode_FAILURE_CODE_RATE_LIMITED},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			body := fmt.Sprintf(`{"error":{"type":%q,"status":%d,"request_id":"req-cursor","retry_after":5}}`, tc.kind, tc.status)
			for _, path := range []string{"result", "error", "stderr"} {
				s := &session{events: make(chan *pb.RecordEnvelope, 16)}
				active := &turn{}
				stderr := &runtimes.StderrTail{}
				var wire string
				switch path {
				case "result":
					wire = fmt.Sprintf(`{"type":"result","is_error":true,"error":%s}`, body)
				case "error":
					wire = fmt.Sprintf(`{"type":"error","error":%s}`, body)
				case "stderr":
					fmt.Fprintln(stderr, body)
				}
				if err := s.readTurn(active, strings.NewReader(wire)); err != nil {
					t.Fatal(err)
				}
				state, failure := active.outcome(nil, nil, pb.CleanupState_CLEANUP_STATE_CONFIRMED, stderr)
				if state != pb.RunState_RUN_STATE_FAILED || failure.GetCode() != tc.code || failure.GetHttpStatus() != int32(tc.status) ||
					failure.GetErrorType() != tc.kind || failure.GetRetryable() != (tc.status == 429) ||
					failure.GetRetryAfterSeconds() != 5 || failure.GetUpstreamRequestId() != "req-cursor" {
					t.Fatalf("%s produced %v, %v", path, state, failure)
				}
			}
		})
	}
}

func TestCursorUsesOnlyReportedUsage(t *testing.T) {
	s := &session{events: make(chan *pb.RecordEnvelope, 16), providerID: "provider"}
	for _, raw := range []string{
		`{"type":"result","subtype":"success"}`,
		`{"type":"result","subtype":"success","usage":{}}`,
		"{\"type\":\"system\",\"subtype\":\"init\",\"model\":\"model\"}\n" +
			`{"type":"result","subtype":"success","usage":{"input_tokens":0,"outputTokens":2,"reasoningTokens":1,"contextWindowTokens":4096,"contextUsedTokens":10}}`,
	} {
		active := &turn{}
		if err := s.readTurn(active, strings.NewReader(raw)); err != nil {
			t.Fatal(err)
		}
		s.completeTurn(active, pb.RunState_RUN_STATE_SUCCEEDED, nil)
	}
	seen := 0
	for len(s.events) > 0 {
		if usage := (<-s.events).GetControlEvent().GetUsage(); usage != nil {
			seen++
			if usage.GetSource() != pb.UsageSource_USAGE_SOURCE_RUNTIME_REPORTED || usage.GetScope() != pb.UsageScope_USAGE_SCOPE_CUMULATIVE ||
				!usage.GetComplete() || usage.GetModelId() != "model" || usage.GetProviderId() != "provider" || usage.GetInputTokens() != 0 ||
				usage.GetOutputTokens() != 2 || usage.GetReasoningTokens() != 1 || usage.GetContextWindowTokens() != 4096 || usage.GetContextUsedTokens() != 10 {
				t.Fatalf("unexpected usage: %v", usage)
			}
		}
	}
	if seen != 1 {
		t.Fatalf("got %d usage events, want 1", seen)
	}
}
