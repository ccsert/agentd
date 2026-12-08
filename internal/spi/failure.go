package spi

import (
	"encoding/json"
	"math"
	"regexp"
	"strconv"
	"strings"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

// UpstreamFailureInput carries raw diagnostic signals observed when a runtime
// fails against an upstream model provider or HTTP gateway.
type UpstreamFailureInput struct {
	HTTPStatus        int
	ErrorType         string
	Message           string
	Evidence          string
	RequestID         string
	RetryAfterSeconds int
	Body              string
	FallbackCode      agentdv1.FailureCode
}

var (
	httpStatusPattern = regexp.MustCompile(`(?i)\b(?:http(?:\s+status)?|status(?:\s+code)?)\s*[:=]?\s*(401|402|403|429|500|502|503|504)\b`)
	bareStatusPattern = regexp.MustCompile(`\b(401|402|403|429)\s+(?:unauthorized|payment required|forbidden|too many requests)\b`)
	retryAfterPattern = regexp.MustCompile(`(?i)\bretry[-_\s]?after\s*[:=]?\s*(\d+)(?:\s*(ms|s|sec|seconds|m|min|minutes))?\b`)
	retryInPattern    = regexp.MustCompile(`(?i)\b(?:try|retry)\s+(?:again\s+)?in\s+(\d+)\s*(ms|s|sec|seconds|m|min|minutes)\b`)
	requestIDPattern  = regexp.MustCompile(`(?i)\b(?:x-[a-z0-9-]+-)?request[-_]?id\s*[:=]\s*"?([A-Za-z0-9._:-]{6,128})"?`)
)

type upstreamErrorEnvelope struct {
	Type      string               `json:"type"`
	Code      string               `json:"code"`
	Message   string               `json:"message"`
	RequestID string               `json:"request_id"`
	ReqIDAlt  string               `json:"requestId"`
	Status    int                  `json:"status"`
	Error     *upstreamErrorObject `json:"error"`
}

type upstreamErrorObject struct {
	Type       string `json:"type"`
	Code       string `json:"code"`
	Message    string `json:"message"`
	RequestID  string `json:"request_id"`
	ReqIDAlt   string `json:"requestId"`
	Status     int    `json:"status"`
	RetryAfter int    `json:"retry_after"`
}

// ClassifyUpstreamFailure normalizes generic upstream HTTP / provider / gateway
// errors into a structured FailureDetail without vendor-specific hardcoding.
func ClassifyUpstreamFailure(in UpstreamFailureInput) *agentdv1.FailureDetail {
	status := in.HTTPStatus
	errType := strings.TrimSpace(in.ErrorType)
	msg := strings.TrimSpace(in.Message)
	reqID := strings.TrimSpace(in.RequestID)
	retryAfter := in.RetryAfterSeconds

	// Parse optional JSON error envelope from body or message.
	for _, candidate := range []string{in.Body, in.Message, in.Evidence} {
		parsed, ok := extractJSONError(candidate)
		if !ok {
			continue
		}
		if status == 0 {
			if parsed.Error != nil && parsed.Error.Status > 0 {
				status = parsed.Error.Status
			} else if parsed.Status > 0 {
				status = parsed.Status
			}
		}
		if errType == "" {
			errType = firstNonEmpty(
				nestedString(parsed.Error, func(o *upstreamErrorObject) string { return o.Code }),
				nestedString(parsed.Error, func(o *upstreamErrorObject) string { return o.Type }),
				parsed.Code,
				parsed.Type,
			)
		}
		if msg == "" {
			msg = firstNonEmpty(
				nestedString(parsed.Error, func(o *upstreamErrorObject) string { return o.Message }),
				parsed.Message,
			)
		}
		if reqID == "" {
			reqID = firstNonEmpty(
				nestedString(parsed.Error, func(o *upstreamErrorObject) string { return o.RequestID }),
				nestedString(parsed.Error, func(o *upstreamErrorObject) string { return o.ReqIDAlt }),
				parsed.RequestID,
				parsed.ReqIDAlt,
			)
		}
		if retryAfter <= 0 && parsed.Error != nil && parsed.Error.RetryAfter > 0 {
			retryAfter = parsed.Error.RetryAfter
		}
	}

	combined := strings.TrimSpace(strings.Join([]string{msg, in.Body, in.Evidence}, "\n"))
	if status == 0 {
		status = parseHTTPStatus(combined)
	}
	if retryAfter <= 0 {
		retryAfter = parseRetryAfterSeconds(combined)
	}
	if reqID == "" {
		reqID = parseRequestID(combined)
	}

	code, retryable := mapUpstreamCode(status, errType, combined, in.FallbackCode)
	if msg == "" {
		msg = strings.TrimSpace(in.Evidence)
	}
	if msg == "" {
		msg = "upstream provider request failed"
	}
	out := &agentdv1.FailureDetail{
		Code:              code,
		Message:           msg,
		Retryable:         retryable,
		Evidence:          strings.TrimSpace(in.Evidence),
		HttpStatus:        clampInt32(status),
		RetryAfterSeconds: clampInt32(retryAfter),
		UpstreamRequestId: reqID,
		ErrorType:         errType,
	}
	return out
}

func mapUpstreamCode(status int, errType, combined string, fallback agentdv1.FailureCode) (agentdv1.FailureCode, bool) {
	lowerType := strings.ToLower(strings.TrimSpace(errType))
	lowerText := strings.ToLower(combined)

	// Explicit budget / credit / spend exhaustion takes precedence when status is 402
	// or error_type/text explicitly denotes budget/credit exhaustion.
	if status == 402 || isBudgetSignal(lowerType, lowerText) {
		return agentdv1.FailureCode_FAILURE_CODE_BUDGET_EXCEEDED, false
	}
	if status == 401 || isAuthSignal(lowerType, lowerText) {
		return agentdv1.FailureCode_FAILURE_CODE_AUTH_EXPIRED, false
	}
	if status == 403 || isPolicySignal(lowerType, lowerText) {
		return agentdv1.FailureCode_FAILURE_CODE_POLICY_REJECTED, false
	}
	if status == 429 || isRateLimitSignal(lowerType, lowerText) {
		return agentdv1.FailureCode_FAILURE_CODE_RATE_LIMITED, true
	}
	if status == 500 || status == 502 || status == 503 || status == 504 {
		if fallback == agentdv1.FailureCode_FAILURE_CODE_UNSPECIFIED {
			fallback = agentdv1.FailureCode_FAILURE_CODE_INTERNAL
		}
		return fallback, true
	}
	if fallback == agentdv1.FailureCode_FAILURE_CODE_UNSPECIFIED {
		fallback = agentdv1.FailureCode_FAILURE_CODE_INTERNAL
	}
	return fallback, false
}

func isBudgetSignal(errType, text string) bool {
	for _, token := range []string{
		"budget_exceeded", "budget exceeded", "spend_limit", "spend limit",
		"insufficient_quota", "insufficient quota", "credit_balance", "credit balance",
		"payment_required", "payment required", "billing_hard_limit", "max_budget",
	} {
		if strings.Contains(errType, token) || strings.Contains(text, token) {
			return true
		}
	}
	return false
}

func isAuthSignal(errType, text string) bool {
	for _, token := range []string{
		"authentication_error", "invalid_api_key", "unauthorized", "auth_expired",
		"token_expired", "token expired", "invalid credentials", "not authenticated",
		"please log in", "login required", "api key is invalid", "invalid x-api-key",
	} {
		if strings.Contains(errType, token) || strings.Contains(text, token) {
			return true
		}
	}
	return false
}

func isPolicySignal(errType, text string) bool {
	for _, token := range []string{
		"permission_error", "permission_denied", "forbidden", "model_not_allowed",
		"model not allowed", "key_disabled", "key disabled", "access_denied",
	} {
		if strings.Contains(errType, token) || strings.Contains(text, token) {
			return true
		}
	}
	return false
}

func isRateLimitSignal(errType, text string) bool {
	for _, token := range []string{
		"rate_limit", "rate limit", "too many requests", "rpm limit", "tpm limit",
		"overloaded_error", "throttl",
	} {
		if strings.Contains(errType, token) || strings.Contains(text, token) {
			return true
		}
	}
	return false
}

func extractJSONError(raw string) (upstreamErrorEnvelope, bool) {
	trimmed := strings.TrimSpace(raw)
	start := strings.IndexByte(trimmed, '{')
	end := strings.LastIndexByte(trimmed, '}')
	if start < 0 || end <= start {
		return upstreamErrorEnvelope{}, false
	}
	var env upstreamErrorEnvelope
	if err := json.Unmarshal([]byte(trimmed[start:end+1]), &env); err != nil {
		return upstreamErrorEnvelope{}, false
	}
	if env.Error == nil && env.Type == "" && env.Code == "" && env.Message == "" && env.Status == 0 {
		return upstreamErrorEnvelope{}, false
	}
	return env, true
}

func parseHTTPStatus(text string) int {
	if m := httpStatusPattern.FindStringSubmatch(text); len(m) == 2 {
		if n, err := strconv.Atoi(m[1]); err == nil {
			return n
		}
	}
	if m := bareStatusPattern.FindStringSubmatch(strings.ToLower(text)); len(m) == 2 {
		if n, err := strconv.Atoi(m[1]); err == nil {
			return n
		}
	}
	return 0
}

func parseRetryAfterSeconds(text string) int {
	for _, re := range []*regexp.Regexp{retryAfterPattern, retryInPattern} {
		m := re.FindStringSubmatch(text)
		if len(m) < 2 {
			continue
		}
		n, err := strconv.Atoi(m[1])
		if err != nil || n <= 0 {
			continue
		}
		unit := ""
		if len(m) >= 3 {
			unit = strings.ToLower(m[2])
		}
		switch unit {
		case "ms":
			return max(1, (n+999)/1000)
		case "m", "min", "minutes":
			return n * 60
		default:
			return n
		}
	}
	return 0
}

func parseRequestID(text string) string {
	if m := requestIDPattern.FindStringSubmatch(text); len(m) == 2 {
		return m[1]
	}
	return ""
}

func nestedString(o *upstreamErrorObject, fn func(*upstreamErrorObject) string) string {
	if o == nil {
		return ""
	}
	return strings.TrimSpace(fn(o))
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

func clampInt32(v int) int32 {
	if v <= 0 {
		return 0
	}
	if v > math.MaxInt32 {
		return math.MaxInt32
	}
	return int32(v)
}
