package codex

import (
	"encoding/json"

	"agentd.dev/agentd/internal/runtimes"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

type turnKey struct{ threadID, turnID string }

func classifyCodexError(message string, code int, fallback pb.FailureCode, data json.RawMessage, envelope ...json.RawMessage) *pb.FailureDetail {
	var fields struct {
		CodexErrorInfo    json.RawMessage `json:"codexErrorInfo"`
		AdditionalDetails string          `json:"additionalDetails"`
	}
	_ = json.Unmarshal(data, &fields)
	additional, _ := json.Marshal(fields.AdditionalDetails)
	in := spi.UpstreamFailureInput{Message: message, Evidence: fields.AdditionalDetails, FallbackCode: fallback}
	if code >= 400 && code <= 599 {
		in.HTTPStatus = code
	}
	var variants map[string]json.RawMessage
	if json.Unmarshal(fields.CodexErrorInfo, &variants) == nil && len(variants) == 1 {
		for _, variant := range variants {
			return runtimes.UpstreamFailure(in, append([]json.RawMessage{data, variant, additional}, envelope...)...)
		}
	}
	// The string variants use lower camel case on the wire. The SPI
	// classifier accepts standard provider error types.
	switch runtimes.DiagnosticText(fields.CodexErrorInfo) {
	case "unauthorized":
		in.ErrorType = "unauthorized"
	case "usageLimitExceeded":
		in.ErrorType = "rate_limit_exceeded"
	}
	return runtimes.UpstreamFailure(in, append([]json.RawMessage{data, additional}, envelope...)...)
}

func (s *session) reportedUsage(n notification, at recordLocation) *pb.UsageMetrics {
	usage := n.Usage.Total
	scope := pb.UsageScope_USAGE_SCOPE_CUMULATIVE
	if !usage.reported() {
		usage = n.Usage.Last
		scope = pb.UsageScope_USAGE_SCOPE_DELTA
	}
	if !usage.reported() {
		return nil
	}
	model, provider := n.Model, n.ModelProvider
	if at.threadID == "" || at.threadID == s.nativeID {
		if model == "" {
			model = s.activeTurnModelLocked(at.turnID)
		}
		if provider == "" {
			provider = s.providerID
		}
	}
	var contextUsed int64
	if n.Usage.Last != nil {
		contextUsed = runtimes.Value(n.Usage.Last.Total)
	}
	return &pb.UsageMetrics{
		InputTokens: runtimes.Value(usage.Input), OutputTokens: runtimes.Value(usage.Output),
		CacheReadTokens: runtimes.Value(usage.Cached), CacheWriteTokens: runtimes.Value(usage.CacheWrite),
		ReasoningTokens: runtimes.Value(usage.Reasoning), ContextWindowTokens: n.Usage.ContextWindow, ContextUsedTokens: contextUsed,
		ModelId: model, ProviderId: provider, Complete: true,
		Source: pb.UsageSource_USAGE_SOURCE_RUNTIME_REPORTED, Scope: scope,
	}
}

func (u *tokenUsage) reported() bool {
	return u != nil && *u != (tokenUsage{})
}
