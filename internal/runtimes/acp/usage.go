package acp

import (
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	acpsdk "github.com/coder/acp-go-sdk"
	"google.golang.org/protobuf/proto"
)

func (s *acpSession) reportPromptUsageLocked(tokens *acpsdk.Usage) {
	if s.usage == nil {
		s.usage = s.newUsage()
	}
	// Usage counters in the ACP payload are session totals as of this prompt response.
	s.usage.InputTokens = tokens.InputTokens
	s.usage.OutputTokens = tokens.OutputTokens
	s.usage.CacheReadTokens = value(tokens.CachedReadTokens)
	s.usage.CacheWriteTokens = value(tokens.CachedWriteTokens)
	s.usage.ReasoningTokens = value(tokens.ThoughtTokens)
	s.controlLocked(&pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_USAGE_REPORTED, Usage: proto.CloneOf(s.usage)})
}

func (s *acpSession) reportContextUsageLocked(nativeID acpsdk.SessionId, path []string, update *acpsdk.SessionUsageUpdate) {
	if nativeID != s.nativeID {
		s.appendContextUsageLocked(nativeID, path, update, &pb.UsageMetrics{
			Source: pb.UsageSource_USAGE_SOURCE_RUNTIME_REPORTED, Scope: pb.UsageScope_USAGE_SCOPE_CUMULATIVE, Complete: true,
		})
		return
	}
	if s.usage == nil {
		s.usage = s.newUsage()
	}
	s.appendContextUsageLocked(nativeID, path, update, s.usage)
}

func (s *acpSession) appendContextUsageLocked(nativeID acpsdk.SessionId, path []string, update *acpsdk.SessionUsageUpdate, usage *pb.UsageMetrics) {
	usage.ContextWindowTokens, usage.ContextUsedTokens = update.Size, update.Used
	if update.Cost != nil && update.Cost.Currency == "USD" {
		usage.EstimatedCostUsd = update.Cost.Amount
	}
	s.recordLocked(&pb.RecordEnvelope{
		NativeSessionId: string(nativeID), AgentPath: path,
		Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
			Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_USAGE_REPORTED, Usage: proto.CloneOf(usage),
		}},
	})
}

func (s *acpSession) newUsage() *pb.UsageMetrics {
	return &pb.UsageMetrics{
		Source: pb.UsageSource_USAGE_SOURCE_RUNTIME_REPORTED, Scope: pb.UsageScope_USAGE_SCOPE_CUMULATIVE,
		Complete: true, ModelId: s.modelID, ProviderId: s.providerID,
	}
}
