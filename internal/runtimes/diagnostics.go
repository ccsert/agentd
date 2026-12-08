package runtimes

import (
	"encoding/json"
	"os/exec"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

// DiagnosticText decodes protocol fields that allow either a string or JSON.
func DiagnosticText(raw json.RawMessage) string {
	if len(raw) == 0 || string(raw) == "null" {
		return ""
	}
	var text string
	if json.Unmarshal(raw, &text) == nil {
		return text
	}
	return string(raw)
}

type errorFields struct {
	Status            json.Number       `json:"status"`
	StatusCode        json.Number       `json:"statusCode"`
	HTTPStatus        json.Number       `json:"http_status"`
	StatusCodeSnake   json.Number       `json:"status_code"`
	HTTPStatusCamel   json.Number       `json:"httpStatus"`
	HTTPStatusCode    json.Number       `json:"httpStatusCode"`
	Code              json.RawMessage   `json:"code"`
	Type              string            `json:"type"`
	ErrorType         string            `json:"error_type"`
	Message           string            `json:"message"`
	RequestID         string            `json:"request_id"`
	UpstreamRequestID string            `json:"upstream_request_id"`
	RequestIDCamel    string            `json:"requestId"`
	RetryAfter        int               `json:"retry_after"`
	RetryAfterCamel   int               `json:"retryAfterSeconds"`
	RetryAfterSeconds int               `json:"retry_after_seconds"`
	Headers           map[string]string `json:"headers"`
	Error             json.RawMessage   `json:"error"`
	Body              json.RawMessage   `json:"body"`
}

var apiErrorStatus = regexp.MustCompile(`(?i)\b(?:api error|unexpected status)\s*[:=]?\s*([45][0-9]{2})\b`)

// UpstreamFailure extracts protocol envelope fields and delegates code and
// retryability decisions to the SPI classifier.
func UpstreamFailure(in spi.UpstreamFailureInput, frames ...json.RawMessage) *pb.FailureDetail {
	var diagnostics []string
	for _, raw := range frames {
		collectErrorFields(&in, &diagnostics, raw, 0)
	}
	in.Body = strings.TrimSpace(strings.Join(append(diagnostics, in.Body), "\n"))
	if in.HTTPStatus == 0 {
		for _, diagnostic := range []string{in.Message, in.Body, in.Evidence} {
			if m := apiErrorStatus.FindStringSubmatch(diagnostic); m != nil {
				in.HTTPStatus, _ = strconv.Atoi(m[1])
				break
			}
		}
	}
	return spi.ClassifyUpstreamFailure(in)
}

func collectErrorFields(in *spi.UpstreamFailureInput, diagnostics *[]string, raw json.RawMessage, depth int) {
	if depth == 3 || len(raw) == 0 || string(raw) == "null" {
		return
	}
	text := DiagnosticText(raw)
	var fields errorFields
	object := text
	if start, end := strings.IndexByte(text, '{'), strings.LastIndexByte(text, '}'); start >= 0 && end > start {
		object = text[start : end+1]
	}
	if !strings.HasPrefix(strings.TrimSpace(object), "{") || !json.Valid([]byte(object)) {
		*diagnostics = append(*diagnostics, text)
		if in.Message == "" {
			in.Message = text
		}
		return
	}
	// Keep independently valid fields even when one vendor-added field has
	// an unexpected type.
	_ = json.Unmarshal([]byte(object), &fields)
	if object != text {
		*diagnostics = append(*diagnostics, text)
	}
	collectErrorFields(in, diagnostics, fields.Error, depth+1)
	collectErrorFields(in, diagnostics, fields.Body, depth+1)
	if in.HTTPStatus == 0 {
		for _, status := range []json.Number{fields.HTTPStatusCode, fields.HTTPStatus, fields.HTTPStatusCamel, fields.StatusCode, fields.StatusCodeSnake, fields.Status} {
			if n, err := status.Int64(); err == nil && n >= 400 && n <= 599 {
				in.HTTPStatus = int(n)
				break
			}
		}
		if status, err := strconv.Atoi(string(fields.Code)); in.HTTPStatus == 0 && err == nil && status >= 400 && status <= 599 {
			in.HTTPStatus = status
		}
	}
	if in.ErrorType == "" {
		var code string
		_ = json.Unmarshal(fields.Code, &code)
		in.ErrorType = firstText(fields.ErrorType, code)
		if in.ErrorType == "" && fields.Type != "error" {
			in.ErrorType = fields.Type
		}
	}
	if in.Message == "" {
		in.Message = fields.Message
	}
	if in.RequestID == "" {
		in.RequestID = firstText(fields.UpstreamRequestID, fields.RequestID, fields.RequestIDCamel, header(fields.Headers, "x-request-id"), header(fields.Headers, "request-id"))
	}
	if in.RetryAfterSeconds == 0 {
		in.RetryAfterSeconds = max(fields.RetryAfterSeconds, fields.RetryAfterCamel, fields.RetryAfter)
		if in.RetryAfterSeconds == 0 {
			in.RetryAfterSeconds, _ = strconv.Atoi(header(fields.Headers, "retry-after"))
		}
	}
	*diagnostics = append(*diagnostics, fields.Message)
}

func firstText(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

func header(headers map[string]string, name string) string {
	for k, v := range headers {
		if strings.EqualFold(k, name) {
			return v
		}
	}
	return ""
}

// UpstreamObserved distinguishes a classified provider error from a local fallback.
func UpstreamObserved(failure *pb.FailureDetail) bool {
	switch failure.GetCode() {
	case pb.FailureCode_FAILURE_CODE_AUTH_EXPIRED, pb.FailureCode_FAILURE_CODE_BUDGET_EXCEEDED,
		pb.FailureCode_FAILURE_CODE_POLICY_REJECTED, pb.FailureCode_FAILURE_CODE_RATE_LIMITED:
		return true
	default:
		return failure.GetHttpStatus() != 0
	}
}

// WithUpstreamDetails keeps metadata from an earlier diagnostic for the same
// failure. A generic wrapper can defer to its more specific upstream cause.
func WithUpstreamDetails(failure, prior *pb.FailureDetail) *pb.FailureDetail {
	if !UpstreamObserved(prior) {
		return failure
	}
	if failure == nil {
		return prior
	}
	if !UpstreamObserved(failure) {
		switch failure.GetCode() {
		case pb.FailureCode_FAILURE_CODE_INTERNAL, pb.FailureCode_FAILURE_CODE_PROCESS_CRASHED:
			return prior
		}
	}
	if failure.GetCode() != prior.GetCode() || (failure.HttpStatus != 0 && prior.HttpStatus != 0 && failure.HttpStatus != prior.HttpStatus) {
		return failure
	}
	if failure.HttpStatus == 0 {
		failure.HttpStatus = prior.HttpStatus
	}
	if failure.RetryAfterSeconds == 0 {
		failure.RetryAfterSeconds = prior.RetryAfterSeconds
	}
	if failure.UpstreamRequestId == "" {
		failure.UpstreamRequestId = prior.UpstreamRequestId
	}
	if failure.ErrorType == "" {
		failure.ErrorType = prior.ErrorType
	}
	return failure
}

var diagnosticToken = regexp.MustCompile(`(?i)\bBearer\s+[A-Za-z0-9._~+/=-]+|\bsk-[A-Za-z0-9_-]{16,}`)

type DiagnosticScrubber struct {
	secrets *strings.Replacer
}

func NewDiagnosticScrubber(spec *pb.RunSpec) DiagnosticScrubber {
	provider := spec.GetModelProvider()
	secrets := []string{provider.GetApiKey()}
	for _, values := range []map[string]string{spec.GetRunCredentials(), provider.GetHeaders()} {
		for _, secret := range values {
			secrets = append(secrets, secret)
		}
	}
	for _, server := range spec.GetMcpServers() {
		secrets = append(secrets, server.GetBearerToken())
		for _, secret := range server.GetEnv() {
			secrets = append(secrets, secret)
		}
	}
	slices.SortFunc(secrets, func(a, b string) int { return len(b) - len(a) })
	var pairs []string
	for _, secret := range secrets {
		if secret != "" {
			pairs = append(pairs, secret, "[REDACTED]")
			quoted, _ := json.Marshal(secret)
			if escaped := string(quoted[1 : len(quoted)-1]); escaped != secret {
				pairs = append(pairs, escaped, "[REDACTED]")
			}
		}
	}
	return DiagnosticScrubber{secrets: strings.NewReplacer(pairs...)}
}

func (s DiagnosticScrubber) Text(value string) string {
	if s.secrets != nil {
		value = s.secrets.Replace(value)
	}
	return diagnosticToken.ReplaceAllString(value, "[REDACTED]")
}

func (s DiagnosticScrubber) Failure(failure *pb.FailureDetail) *pb.FailureDetail {
	if failure != nil {
		failure.Message = s.Text(failure.Message)
		failure.Evidence = s.Text(failure.Evidence)
		failure.UpstreamRequestId = s.Text(failure.UpstreamRequestId)
		failure.ErrorType = s.Text(failure.ErrorType)
	}
	return failure
}

const stderrLimit = 8192

// StderrTail keeps a bounded diagnostic buffer while the subprocess runs.
type StderrTail struct {
	mu   sync.Mutex
	data []byte
}

func CaptureStderr(cmd *exec.Cmd, waitDelay time.Duration) *StderrTail {
	tail := &StderrTail{}
	cmd.Stderr = tail
	// A descendant retaining stderr must not prevent the process from being reaped.
	if cmd.WaitDelay == 0 {
		cmd.WaitDelay = waitDelay
	}
	return tail
}

func (s *StderrTail) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	keep := min(len(p), stderrLimit)
	if overflow := len(s.data) + keep - stderrLimit; overflow > 0 {
		s.data = s.data[:copy(s.data, s.data[overflow:])]
	}
	s.data = append(s.data, p[len(p)-keep:]...)
	return len(p), nil
}

func (s *StderrTail) Text() string {
	if s == nil {
		return ""
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return strings.ToValidUTF8(string(s.data), "\uFFFD")
}

// Reset starts a new diagnostic scope for a reused subprocess.
func (s *StderrTail) Reset() {
	if s != nil {
		s.mu.Lock()
		s.data = s.data[:0]
		s.mu.Unlock()
	}
}

// Failure returns a structured upstream error when stderr supplies enough evidence.
func (s *StderrTail) Failure(fallback pb.FailureCode) *pb.FailureDetail {
	evidence := s.Text()
	lines := strings.Split(evidence, "\n")
	for i := len(lines) - 1; i >= 0; i-- {
		failure := UpstreamFailure(spi.UpstreamFailureInput{
			Evidence: lines[i], FallbackCode: fallback,
		}, json.RawMessage(lines[i]))
		if UpstreamObserved(failure) {
			return failure
		}
	}
	return nil
}
