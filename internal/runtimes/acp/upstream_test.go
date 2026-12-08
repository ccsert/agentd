package acp

import (
	"fmt"
	"testing"

	"agentd.dev/agentd/internal/runtimes"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	acpsdk "github.com/coder/acp-go-sdk"
)

func TestACPPromptClassifiesUpstreamErrors(t *testing.T) {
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
			data := map[string]any{
				"error":          map[string]string{"type": tc.kind, "request_id": "req-acp"},
				"headers":        map[string]string{"Retry-After": "8"},
				"httpStatusCode": tc.status,
			}
			for _, rpcCode := range []int{tc.status, -32603} {
				s := &acpSession{}
				failure := s.promptFailure(acpsdk.NewRequestError(rpcCode, "provider request failed", data))
				if failure.GetCode() != tc.code || failure.GetHttpStatus() != int32(tc.status) || failure.GetErrorType() != tc.kind ||
					failure.GetRetryable() != (tc.status == 429) || failure.GetRetryAfterSeconds() != 8 || failure.GetUpstreamRequestId() != "req-acp" {
					t.Fatalf("unexpected failure: %v", failure)
				}
			}
			stderr := &runtimes.StderrTail{}
			fmt.Fprintf(stderr, "HTTP %d {\"error\":{\"type\":%q}}\n", tc.status, tc.kind)
			s := &acpSession{stderr: stderr}
			failure := s.promptFailure(acpsdk.NewInternalError(nil))
			if failure.GetCode() != tc.code || failure.GetHttpStatus() != int32(tc.status) {
				t.Fatalf("unexpected stderr fallback: %v", failure)
			}
		})
	}
}

func TestACPUsageReportsContextAndPromptTotals(t *testing.T) {
	s := &acpSession{nativeID: "root", records: newRecordStream("stream"), modelID: "model", providerID: "provider"}
	if s.usage != nil {
		t.Fatal("ACP has usage before any native update")
	}
	update := acpsdk.SessionNotification{
		SessionId: "root",
		Update: acpsdk.SessionUpdate{UsageUpdate: &acpsdk.SessionUsageUpdate{
			SessionUpdate: "usage_update", Used: 30, Size: 4096, Cost: &acpsdk.Cost{Currency: "USD", Amount: 0.125},
		}},
	}
	if err := s.SessionUpdate(t.Context(), update); err != nil {
		t.Fatal(err)
	}
	thought := int64(9)
	s.reportPromptUsageLocked(&acpsdk.Usage{InputTokens: 21, OutputTokens: 13})
	s.reportPromptUsageLocked(&acpsdk.Usage{InputTokens: 31, OutputTokens: 15, ThoughtTokens: &thought})
	s.records.finish()
	var events []*pb.UsageMetrics
	for record := range s.Events() {
		if usage := record.GetControlEvent().GetUsage(); usage != nil {
			events = append(events, usage)
		}
	}
	if len(events) != 3 {
		t.Fatalf("got %d usage records", len(events))
	}
	last := events[2]
	if events[0].GetInputTokens() != 0 || events[1].GetInputTokens() != 21 ||
		last.GetInputTokens() != 31 || last.GetOutputTokens() != 15 || last.GetReasoningTokens() != 9 ||
		last.GetContextWindowTokens() != 4096 || last.GetContextUsedTokens() != 30 || last.GetEstimatedCostUsd() != 0.125 ||
		last.GetScope() != pb.UsageScope_USAGE_SCOPE_CUMULATIVE || last.GetSource() != pb.UsageSource_USAGE_SOURCE_RUNTIME_REPORTED ||
		!last.GetComplete() || last.GetModelId() != "model" || last.GetProviderId() != "provider" {
		t.Fatalf("unexpected usage sequence: %v", events)
	}
}
