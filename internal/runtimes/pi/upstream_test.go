package pi

import (
	"encoding/json"
	"fmt"
	"testing"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestPiUpstreamErrors(t *testing.T) {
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
			s := &session{}
			body := fmt.Sprintf(`{"statusCode":%d,"type":%q,"retryAfterSeconds":6,"requestId":"req-pi"}`, tc.status, tc.kind)
			for _, raw := range []string{
				fmt.Sprintf(`{"type":"response","success":false,"error":%s}`, body),
				fmt.Sprintf(`{"type":"agent_error","error":%s}`, body),
				fmt.Sprintf(`{"type":"turn_end","message":{"role":"assistant","stopReason":"error","error":%s}}`, body),
			} {
				var event frame
				if err := json.Unmarshal([]byte(raw), &event); err != nil {
					t.Fatal(err)
				}
				var failure *pb.FailureDetail
				if event.Type == "response" {
					failure = s.rpcFailure(event)
				} else {
					s.project(event, raw)
					failure = s.failure
				}
				if failure.GetCode() != tc.code || failure.GetHttpStatus() != int32(tc.status) || failure.GetErrorType() != tc.kind ||
					failure.GetRetryable() != (tc.status == 429) || failure.GetRetryAfterSeconds() != 6 || failure.GetUpstreamRequestId() != "req-pi" {
					t.Fatalf("%s produced %v", event.Type, failure)
				}
			}
		})
	}
}

func TestPiGatewayFailureEvidence(t *testing.T) {
	for _, tc := range []struct {
		status    int32
		kind, msg string
		code      pb.FailureCode
	}{
		{401, "access_not_found", "The credential does not exist or has been revoked.", pb.FailureCode_FAILURE_CODE_AUTH_EXPIRED},
		{402, "budget_exceeded", "The budget was exhausted.", pb.FailureCode_FAILURE_CODE_BUDGET_EXCEEDED},
		{429, "request_limited", "request limit exceeded (1/1, resets every 5m)", pb.FailureCode_FAILURE_CODE_RATE_LIMITED},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			body := fmt.Sprintf(`{"type":%q,"message":%q,"extra_fields":{"requestId":"req-pi-gateway","retry_after":8}}`, tc.kind, tc.msg)
			raw := fmt.Sprintf("%d: %s", tc.status, body)
			for _, event := range []string{
				fmt.Sprintf(`{"type":"message_end","message":{"role":"assistant","stopReason":"error","errorMessage":%q}}`, raw),
				fmt.Sprintf(`{"type":"agent_error","error":%q}`, raw),
				fmt.Sprintf(`{"type":"agent_error","errorMessage":"%d: request failed","error":%s}`, tc.status, body),
			} {
				var f frame
				if err := json.Unmarshal([]byte(event), &f); err != nil {
					t.Fatal(err)
				}
				s := &session{}
				s.project(f, event)
				got := s.failure
				if got.GetCode() != tc.code || got.GetHttpStatus() != tc.status || got.GetErrorType() != tc.kind ||
					got.GetRetryable() != (tc.status == 429) || got.GetUpstreamRequestId() != "req-pi-gateway" || got.GetRetryAfterSeconds() != 8 {
					t.Fatalf("unexpected %s failure: %v", f.Type, got)
				}
			}
		})
	}
}

func TestPiUsageAccumulatesAssistantMessages(t *testing.T) {
	s := &session{recording: true, events: make(chan *pb.RecordEnvelope, 10)}
	s.sessionOpened(json.RawMessage(`{"sessionId":"root","model":{"id":"model","provider":"provider","contextWindow":4096}}`))
	<-s.events
	for _, raw := range []string{
		`{"message":{"role":"assistant","usage":{}}}`,
		`{"message":{"role":"assistant","usage":{"input":0,"output":2,"reasoningTokens":1,"contextUsedTokens":11}}}`,
		`{"message":{"role":"assistant","usage":{"input":4,"output":1,"reasoningTokens":1,"contextUsedTokens":19}}}`,
	} {
		s.messageOutcome("message_end", raw)
	}
	if len(s.events) != 2 {
		t.Fatalf("got %d usage snapshots", len(s.events))
	}
	first := (<-s.events).GetControlEvent().GetUsage()
	last := (<-s.events).GetControlEvent().GetUsage()
	if first.GetInputTokens() != 0 || first.GetContextUsedTokens() != 11 || last.GetInputTokens() != 4 ||
		last.GetOutputTokens() != 3 || last.GetReasoningTokens() != 2 || last.GetContextUsedTokens() != 19 ||
		last.GetContextWindowTokens() != 4096 || last.GetModelId() != "model" || last.GetProviderId() != "provider" ||
		last.GetScope() != pb.UsageScope_USAGE_SCOPE_CUMULATIVE || last.GetSource() != pb.UsageSource_USAGE_SOURCE_RUNTIME_REPORTED || !last.GetComplete() {
		t.Fatalf("unexpected usage snapshots: %v, %v", first, last)
	}
}

func TestPiSessionStatsEnrichContextWithoutCountingResumedHistory(t *testing.T) {
	s := &session{
		recording: true, events: make(chan *pb.RecordEnvelope, 10), writes: make(chan request, 1),
		turnID: "turn-1", outcome: pb.RunState_RUN_STATE_SUCCEEDED,
	}
	s.messageOutcome("message_end", `{"message":{"role":"assistant","usage":{"input":4}}}`)
	s.settle(false)
	req := <-s.writes
	if req.Type != "get_session_stats" {
		t.Fatalf("sent %v", req)
	}
	s.receive(frame{Type: "response", ID: req.ID, Command: req.Type, Success: true,
		Data: json.RawMessage(`{"tokens":{"input":1000},"contextUsage":{"tokens":70,"contextWindow":4096}}`)}, "{}")
	<-s.events // original usage
	<-s.events // turn ended
	<-s.events // native response
	record := <-s.events
	usage := record.GetControlEvent().GetUsage()
	if record.GetTurnId() != "turn-1" || usage.GetInputTokens() != 4 || usage.GetContextUsedTokens() != 70 || usage.GetContextWindowTokens() != 4096 {
		t.Fatalf("unexpected stats projection: %v", record)
	}
}

func TestPiDeliverProjectsUpstreamRPCRejection(t *testing.T) {
	s := openFake(t, "upstream-rejected", &pb.RunSpec{})
	result, err := s.Deliver(t.Context(), "command", nil, &pb.DeliverInputCommand{Content: "hello"})
	if err != nil {
		t.Fatal(err)
	}
	failure := result.GetFailure()
	if result.GetAccepted() || result.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_FAILED ||
		failure.GetCode() != pb.FailureCode_FAILURE_CODE_RATE_LIMITED || failure.GetHttpStatus() != 429 ||
		failure.GetErrorType() != "rate_limit_error" || failure.GetUpstreamRequestId() != "req-pi-429" ||
		failure.GetRetryAfterSeconds() != 10 || !failure.GetRetryable() {
		t.Fatalf("unexpected delivery receipt: %v", result)
	}
}
