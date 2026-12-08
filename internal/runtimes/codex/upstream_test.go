package codex

import (
	"fmt"
	"testing"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestCodexUpstreamNotifications(t *testing.T) {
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
			s := newSession(spi.OpenRequest{})
			s.nativeID = "root"
			raw := fmt.Sprintf(`{"method":"error","params":{"threadId":"root","turnId":"turn","error":{"message":"provider rejected the request","codexErrorInfo":{"httpConnectionFailed":{"httpStatusCode":%d}},"additionalDetails":"{\"error\":{\"type\":\"%s\",\"request_id\":\"req-codex\",\"retry_after\":9}}"}}}`, tc.status, tc.kind)
			s.handleFrame([]byte(raw), len(raw))
			raw = `{"method":"turn/completed","params":{"threadId":"root","turn":{"id":"turn","status":"failed"}}}`
			s.handleFrame([]byte(raw), len(raw))
			for _, kind := range []pb.ControlEventKind{pb.ControlEventKind_CONTROL_EVENT_KIND_WARNING, pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED} {
				<-s.Events() // inbound native frame
				event := (<-s.Events()).GetControlEvent()
				failure := event.GetFailure()
				if event.GetKind() != kind || failure.GetCode() != tc.code || failure.GetHttpStatus() != int32(tc.status) ||
					failure.GetRetryable() != (tc.status == 429) || failure.GetRetryAfterSeconds() != 9 ||
					failure.GetUpstreamRequestId() != "req-codex" || failure.GetErrorType() != tc.kind {
					t.Fatalf("unexpected projection: %v", event)
				}
			}
		})
	}
}

func TestCodexUsageSnapshotAndDelta(t *testing.T) {
	s := newSession(spi.OpenRequest{Spec: &pb.RunSpec{
		Model: "fixture-model", ModelProvider: &pb.ModelProviderConfig{ProviderId: "fixture-provider"},
	}})
	for _, tc := range []struct {
		wire  string
		scope pb.UsageScope
		input int64
		think int64
	}{
		{`{"total":{"inputTokens":78,"reasoningOutputTokens":13},"last":{"inputTokens":4,"totalTokens":8},"modelContextWindow":1000}`, pb.UsageScope_USAGE_SCOPE_CUMULATIVE, 78, 13},
		{`{"last":{"inputTokens":4,"reasoningOutputTokens":2,"totalTokens":8},"modelContextWindow":1000}`, pb.UsageScope_USAGE_SCOPE_DELTA, 4, 2},
		{`{"total":{},"last":null}`, pb.UsageScope_USAGE_SCOPE_UNSPECIFIED, 0, 0},
	} {
		raw := fmt.Sprintf(`{"method":"thread/tokenUsage/updated","params":{"tokenUsage":%s}}`, tc.wire)
		s.handleFrame([]byte(raw), len(raw))
		<-s.Events()
		if tc.scope == pb.UsageScope_USAGE_SCOPE_UNSPECIFIED {
			if len(s.events) != 0 {
				t.Fatal("empty usage generated a usage event")
			}
			continue
		}
		usage := (<-s.Events()).GetControlEvent().GetUsage()
		if usage.GetSource() != pb.UsageSource_USAGE_SOURCE_RUNTIME_REPORTED || !usage.GetComplete() || usage.GetScope() != tc.scope ||
			usage.GetModelId() != "fixture-model" || usage.GetProviderId() != "fixture-provider" ||
			usage.GetInputTokens() != tc.input || usage.GetReasoningTokens() != tc.think ||
			usage.GetContextWindowTokens() != 1000 || usage.GetContextUsedTokens() != 8 {
			t.Fatalf("unexpected usage: %v", usage)
		}
	}
}
