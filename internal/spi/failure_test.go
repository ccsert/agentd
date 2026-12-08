package spi

import (
	"strconv"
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
			wantErrorType:  "authentication_error",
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

func TestParseHTTPStatusColon(t *testing.T) {
	for _, status := range []int{401, 402, 403, 429, 500, 502, 503, 504} {
		for _, prefix := range []string{"", "Request failed ", "Diagnostic:\n"} {
			text := prefix + strconv.Itoa(status) + `: {"message":"upstream failed"}`
			if got := parseHTTPStatus(text); got != status {
				t.Errorf("%q got %d, want %d", text, got, status)
			}
		}
	}
	for _, text := range []string{
		"connect to http://127.0.0.1:4010", "http://localhost:401/path", "12:401: malformed time", "at 500:42 UTC",
		`{"port":401,"next":429}`, "worker.go:401: panic", "line 401: invalid format", "port 503: offline", "1401: local ID",
	} {
		if got := parseHTTPStatus(text); got != 0 {
			t.Errorf("%q matched status %d", text, got)
		}
	}
}

func TestUpstreamExtraFields(t *testing.T) {
	for _, tc := range []struct {
		body, kind, requestID string
		status, retryAfter    int32
		code                  agentdv1.FailureCode
	}{
		{`{"type":"error","error":{"message":"request limit exceeded"},"extra_fields":{"error_type":"request_limited","requestId":"req-top-extra","status_code":429,"retry_after":12}}`,
			"request_limited", "req-top-extra", 429, 12, agentdv1.FailureCode_FAILURE_CODE_RATE_LIMITED},
		{`{"error":{"extra_fields":{"error_type":"access_not_found","request_id":"req-inner-extra","status_code":401,"retry_after":3}}}`,
			"access_not_found", "req-inner-extra", 401, 3, agentdv1.FailureCode_FAILURE_CODE_AUTH_EXPIRED},
		{`{"type":"budget_exceeded","request_id":"req-primary","status_code":402,"retry_after":2,"error":{"extra_fields":{"error_type":"request_limited","request_id":"req-extra","status_code":429,"retry_after":12}}}`,
			"budget_exceeded", "req-primary", 402, 2, agentdv1.FailureCode_FAILURE_CODE_BUDGET_EXCEEDED},
		{`{"error_type":"policy_access_denied","message":"The credential does not exist or has been revoked."}`,
			"policy_access_denied", "", 0, 0, agentdv1.FailureCode_FAILURE_CODE_AUTH_EXPIRED},
		{`{"type":"request_limited"}`, "request_limited", "", 0, 0, agentdv1.FailureCode_FAILURE_CODE_RATE_LIMITED},
	} {
		got := ClassifyUpstreamFailure(UpstreamFailureInput{Body: tc.body})
		if got.GetCode() != tc.code || got.GetErrorType() != tc.kind || got.GetUpstreamRequestId() != tc.requestID ||
			got.GetHttpStatus() != tc.status || got.GetRetryAfterSeconds() != tc.retryAfter ||
			got.GetRetryable() != (tc.code == agentdv1.FailureCode_FAILURE_CODE_RATE_LIMITED) {
			t.Errorf("%s produced %v", tc.body, got)
		}
	}
}
