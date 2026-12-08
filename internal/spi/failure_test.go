package spi

import (
	"testing"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestClassifyUpstreamFailure(t *testing.T) {
	tests := []struct {
		name           string
		in             UpstreamFailureInput
		wantCode       agentdv1.FailureCode
		wantRetryable  bool
		wantHTTPStatus int32
		wantRetryAfter int32
		wantRequestID  string
		wantErrorType  string
	}{
		{
			name: "401 unauthorized",
			in: UpstreamFailureInput{
				HTTPStatus: 401,
				Message:    "HTTP 401 Unauthorized (request_id=req_auth_12345)",
			},
			wantCode:       agentdv1.FailureCode_FAILURE_CODE_AUTH_EXPIRED,
			wantRetryable:  false,
			wantHTTPStatus: 401,
			wantRequestID:  "req_auth_12345",
		},
		{
			name: "402 budget exceeded",
			in: UpstreamFailureInput{
				HTTPStatus: 402,
				Body:       `{"error":{"type":"budget_exceeded","message":"virtual key budget exceeded","request_id":"req_budget_99"}}`,
			},
			wantCode:       agentdv1.FailureCode_FAILURE_CODE_BUDGET_EXCEEDED,
			wantRetryable:  false,
			wantHTTPStatus: 402,
			wantRequestID:  "req_budget_99",
			wantErrorType:  "budget_exceeded",
		},
		{
			name: "403 policy forbidden",
			in: UpstreamFailureInput{
				HTTPStatus: 403,
				Message:    "403 Forbidden: model_not_allowed",
			},
			wantCode:       agentdv1.FailureCode_FAILURE_CODE_POLICY_REJECTED,
			wantRetryable:  false,
			wantHTTPStatus: 403,
		},
		{
			name: "429 rate limited with retry-after",
			in: UpstreamFailureInput{
				Message: `status 429 too many requests; retry-after: 12s; x-gateway-request-id: req_rl_777`,
			},
			wantCode:       agentdv1.FailureCode_FAILURE_CODE_RATE_LIMITED,
			wantRetryable:  true,
			wantHTTPStatus: 429,
			wantRetryAfter: 12,
			wantRequestID:  "req_rl_777",
		},
		{
			name: "429 insufficient quota maps to non-retryable budget exceeded",
			in: UpstreamFailureInput{
				HTTPStatus: 429,
				Body:       `{"error":{"code":"insufficient_quota","message":"You exceeded your current quota"}}`,
			},
			wantCode:       agentdv1.FailureCode_FAILURE_CODE_BUDGET_EXCEEDED,
			wantRetryable:  false,
			wantHTTPStatus: 429,
			wantErrorType:  "insufficient_quota",
		},
		{
			name: "503 transient upstream error",
			in: UpstreamFailureInput{
				HTTPStatus:   503,
				Message:      "service unavailable, try again in 5s",
				FallbackCode: agentdv1.FailureCode_FAILURE_CODE_INTERNAL,
			},
			wantCode:       agentdv1.FailureCode_FAILURE_CODE_INTERNAL,
			wantRetryable:  true,
			wantHTTPStatus: 503,
			wantRetryAfter: 5,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := ClassifyUpstreamFailure(tc.in)
			if got.GetCode() != tc.wantCode {
				t.Fatalf("code = %v, want %v", got.GetCode(), tc.wantCode)
			}
			if got.GetRetryable() != tc.wantRetryable {
				t.Fatalf("retryable = %v, want %v", got.GetRetryable(), tc.wantRetryable)
			}
			if got.GetHttpStatus() != tc.wantHTTPStatus {
				t.Fatalf("http_status = %d, want %d", got.GetHttpStatus(), tc.wantHTTPStatus)
			}
			if got.GetRetryAfterSeconds() != tc.wantRetryAfter {
				t.Fatalf("retry_after_seconds = %d, want %d", got.GetRetryAfterSeconds(), tc.wantRetryAfter)
			}
			if tc.wantRequestID != "" && got.GetUpstreamRequestId() != tc.wantRequestID {
				t.Fatalf("upstream_request_id = %q, want %q", got.GetUpstreamRequestId(), tc.wantRequestID)
			}
			if tc.wantErrorType != "" && got.GetErrorType() != tc.wantErrorType {
				t.Fatalf("error_type = %q, want %q", got.GetErrorType(), tc.wantErrorType)
			}
		})
	}
}
