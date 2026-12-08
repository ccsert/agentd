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
	httpStatusPattern  = regexp.MustCompile(`(?i)\b(?:http(?:\s+status)?|status(?:\s+code)?)\s*[:=]?\s*(401|402|403|429|500|502|503|504)\b`)
	statusColonPattern = regexp.MustCompile(`(?i)(?:^|\s)(401|402|403|429|500|502|503|504)\s*:[ \t]*(?:[^0-9:\s]|$|\n)`)
	bareStatusPattern  = regexp.MustCompile(`(?i)\b(401|402|403|429)\s+(?:unauthorized|payment required|forbidden|too many requests)\b`)
	retryAfterPattern  = regexp.MustCompile(`(?i)\bretry[-_\s]?after\s*[:=]?\s*(\d+)(?:\s*(ms|s|sec|seconds|m|min|minutes))?\b`)
	retryInPattern     = regexp.MustCompile(`(?i)\b(?:try|retry)\s+(?:again\s+)?in\s+(\d+)\s*(ms|s|sec|seconds|m|min|minutes)\b`)
	requestIDPattern   = regexp.MustCompile(`(?i)\b(?:x-[a-z0-9-]+-)?request[-_]?id\s*[:=]\s*"?([A-Za-z0-9._:-]{6,128})"?`)
)

type upstreamErrorEnvelope struct {
	upstreamErrorObject
	Error upstreamErrorObject `json:"error"`
}

type upstreamErrorObject struct {
	Type    string `json:"type"`
	Code    string `json:"code"`
	Message string `json:"message"`
	Status  int    `json:"status"`
	upstreamErrorFields
	Extra upstreamErrorFields `json:"extra_fields"`
}

type upstreamErrorFields struct {
	ErrorType  string `json:"error_type"`
	RequestID  string `json:"request_id"`
	ReqIDAlt   string `json:"requestId"`
	StatusCode int    `json:"status_code"`
	RetryAfter int    `json:"retry_after"`
}

func (o upstreamErrorObject) kind() string {
	kind := o.Type
	if kind == "error" {
		kind = ""
	}
	return firstNonEmpty(o.ErrorType, o.Code, kind)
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
		nested, top := parsed.Error, parsed.upstreamErrorObject
		if status == 0 {
			status = firstPositive(nested.StatusCode, nested.Status, top.StatusCode, top.Status,
				nested.Extra.StatusCode, top.Extra.StatusCode)
		}
		if errType == "" {
			errType = firstNonEmpty(nested.kind(), top.kind(), nested.Extra.ErrorType, top.Extra.ErrorType)
		}
		if msg == "" {
			msg = firstNonEmpty(nested.Message, top.Message)
		}
		if reqID == "" {
			reqID = firstNonEmpty(nested.RequestID, nested.ReqIDAlt, top.RequestID, top.ReqIDAlt,
				nested.Extra.RequestID, nested.Extra.ReqIDAlt, top.Extra.RequestID, top.Extra.ReqIDAlt)
		}
		if retryAfter <= 0 {
			retryAfter = firstPositive(nested.RetryAfter, top.RetryAfter, nested.Extra.RetryAfter, top.Extra.RetryAfter)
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
	if errType == "" && status == 401 {
		// Some clients preserve the HTTP status and message but discard the error type.
		errType = "authentication_error"
	}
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
		"authentication_error", "authentication_failed", "invalid_api_key", "unauthorized", "auth_expired",
		"access_not_found", "credential does not exist", "has been revoked", "revoked credential",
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
		"overloaded_error", "throttl", "request_limited", "request limit exceeded",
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
	if start < 0 {
		return upstreamErrorEnvelope{}, false
	}
	var object json.RawMessage
	if err := json.NewDecoder(strings.NewReader(trimmed[start:])).Decode(&object); err != nil {
		return upstreamErrorEnvelope{}, false
	}
	var env upstreamErrorEnvelope
	// Keep valid fields even when an optional field has an unexpected type.
	_ = json.Unmarshal(object, &env)
	return env, true
}

func parseHTTPStatus(text string) int {
	for _, pattern := range []*regexp.Regexp{httpStatusPattern, bareStatusPattern} {
		if m := pattern.FindStringSubmatch(text); len(m) == 2 {
			n, _ := strconv.Atoi(m[1])
			return n
		}
	}
	for _, match := range statusColonPattern.FindAllStringSubmatchIndex(text, -1) {
		prefix := strings.Fields(text[:match[2]])
		if len(prefix) > 0 {
			switch strings.ToLower(strings.TrimSuffix(prefix[len(prefix)-1], ":")) {
			case "line", "port", "column":
				continue
			}
		}
		n, _ := strconv.Atoi(text[match[2]:match[3]])
		return n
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

func firstPositive(values ...int) int {
	for _, value := range values {
		if value > 0 {
			return value
		}
	}
	return 0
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
