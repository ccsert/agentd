package claude

import (
	"agentd.dev/agentd/internal/runtimes"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

type usage struct {
	Input         *int64 `json:"input_tokens"`
	Output        *int64 `json:"output_tokens"`
	CacheRead     *int64 `json:"cache_read_input_tokens"`
	CacheCreation *int64 `json:"cache_creation_input_tokens"`
	Reasoning     *int64 `json:"reasoning_tokens"`
	ContextWindow *int64 `json:"context_window_tokens"`
	ContextUsed   *int64 `json:"context_used_tokens"`
}

type modelUsage struct {
	Input         *int64 `json:"inputTokens"`
	Output        *int64 `json:"outputTokens"`
	CacheRead     *int64 `json:"cacheReadInputTokens"`
	CacheCreation *int64 `json:"cacheCreationInputTokens"`
	Reasoning     *int64 `json:"reasoningTokens"`
	ContextWindow *int64 `json:"contextWindow"`
	ContextUsed   *int64 `json:"contextUsedTokens"`
}

func (s *session) reportedUsage(f frame) *pb.UsageMetrics {
	u := runtimes.Value(f.Usage)
	out := &pb.UsageMetrics{
		Source: pb.UsageSource_USAGE_SOURCE_RUNTIME_REPORTED, Scope: pb.UsageScope_USAGE_SCOPE_CUMULATIVE,
		Complete: true, ModelId: f.Model, ProviderId: s.providerID, EstimatedCostUsd: runtimes.Value(f.TotalCost),
	}
	reported := u != (usage{}) || f.TotalCost != nil
	for id, model := range f.ModelUsage {
		reported = reported || model != (modelUsage{})
		if len(f.ModelUsage) == 1 || id == out.ModelId || (out.ModelId == "" && f.Parent == "" && id == s.modelID) {
			out.ModelId = id
			out.ContextWindowTokens = runtimes.Value(model.ContextWindow)
			out.ContextUsedTokens = runtimes.Value(model.ContextUsed)
		}
		out.InputTokens += runtimes.Value(model.Input)
		out.OutputTokens += runtimes.Value(model.Output)
		out.CacheReadTokens += runtimes.Value(model.CacheRead)
		out.CacheWriteTokens += runtimes.Value(model.CacheCreation)
		out.ReasoningTokens += runtimes.Value(model.Reasoning)
	}
	if !reported {
		return nil
	}
	if out.ModelId == "" && len(f.ModelUsage) == 0 && f.Parent == "" {
		out.ModelId = s.modelID
	}
	if u.Input != nil {
		out.InputTokens = *u.Input
	}
	if u.Output != nil {
		out.OutputTokens = *u.Output
	}
	if u.CacheRead != nil {
		out.CacheReadTokens = *u.CacheRead
	}
	if u.CacheCreation != nil {
		out.CacheWriteTokens = *u.CacheCreation
	}
	if u.Reasoning != nil {
		out.ReasoningTokens = *u.Reasoning
	}
	if u.ContextWindow != nil {
		out.ContextWindowTokens = *u.ContextWindow
	}
	if u.ContextUsed != nil {
		out.ContextUsedTokens = *u.ContextUsed
	}
	return out
}
