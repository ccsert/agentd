package core

import (
	"strings"
	"testing"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
)

func TestRunOutcomeMergesUsage(t *testing.T) {
	var outcome runOutcome
	observe := func(kind pb.ControlEventKind, usage *pb.UsageMetrics) {
		t.Helper()
		before := proto.CloneOf(usage)
		outcome.observe(&pb.RecordEnvelope{Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
			Kind: kind, Usage: usage,
		}}})
		if !proto.Equal(before, usage) || outcome.usage == usage {
			t.Fatal("run outcome mutated or retained the usage input")
		}
	}
	const delta = pb.UsageScope_USAGE_SCOPE_DELTA
	const cumulative = pb.UsageScope_USAGE_SCOPE_CUMULATIVE
	const reported = pb.ControlEventKind_CONTROL_EVENT_KIND_USAGE_REPORTED
	observe(reported, &pb.UsageMetrics{
		Scope: delta, InputTokens: 100, OutputTokens: 20, CacheReadTokens: 7,
		CacheWriteTokens: 2, ReasoningTokens: 12, EstimatedCostUsd: 0.25, IncludesChildren: true,
		Source: pb.UsageSource_USAGE_SOURCE_RUNTIME_REPORTED, ModelId: "old-model", ContextWindowTokens: 4096,
	})
	if outcome.usage.GetScope() != cumulative {
		t.Fatal("a single delta must also yield a cumulative terminal total")
	}
	observe(reported, &pb.UsageMetrics{
		Scope: delta, InputTokens: 30, OutputTokens: 30, CacheReadTokens: 3,
		CacheWriteTokens: 2, ReasoningTokens: 8, EstimatedCostUsd: 0.5, Complete: true,
		ModelId: "new-model", ProviderId: "provider-id", ContextUsedTokens: 800,
	})
	observe(reported, &pb.UsageMetrics{
		Scope: cumulative, InputTokens: 160, OutputTokens: 40, CacheReadTokens: 11, ContextUsedTokens: 500,
		Source: pb.UsageSource_USAGE_SOURCE_GATEWAY_AUTHORITATIVE,
	})
	observe(pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL, &pb.UsageMetrics{
		InputTokens: 120, OutputTokens: 60, CacheWriteTokens: 1, ReasoningTokens: 2, EstimatedCostUsd: 0.125,
	})
	want := &pb.UsageMetrics{
		Scope: cumulative, InputTokens: 160, OutputTokens: 60, CacheReadTokens: 11,
		CacheWriteTokens: 4, ReasoningTokens: 20, EstimatedCostUsd: 0.75, Complete: true, IncludesChildren: true,
		Source: pb.UsageSource_USAGE_SOURCE_GATEWAY_AUTHORITATIVE, ModelId: "new-model", ProviderId: "provider-id",
		ContextWindowTokens: 0, ContextUsedTokens: 500,
	}
	if !proto.Equal(outcome.usage, want) {
		t.Fatalf("usage = %v, want %v", outcome.usage, want)
	}
}

func TestRecoveryFactsFromRedactedSemanticRecords(t *testing.T) {
	const secret = "fixture-private-value"
	r := NewRedactor(secret)
	record := func(kind pb.SemanticEventKind, text, name string) *pb.RecordEnvelope {
		env := &pb.RecordEnvelope{Payload: &pb.RecordEnvelope_SemanticEvent{SemanticEvent: &pb.SemanticEvent{
			Kind: kind, Text: text, ToolName: name, ArgumentsJson: `{"ref":"never-copy-arguments"}`,
		}}}
		if err := r.Process(t.Context(), env); err != nil {
			t.Fatal(err)
		}
		return env
	}
	var outcome runOutcome
	outcome.observe(record(pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA, "partial "+secret, ""))
	for range 10 {
		outcome.observe(record(pb.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_COMPLETED, "", "tool-"+secret))
	}
	handoff := &pb.RecoveryHandoff{}
	outcome.fillHandoffText(handoff, r)
	fillHandoffDiff(handoff, &pb.WorkspaceDiffStats{
		Dirty: true, FilesChanged: 2, Additions: 4, Deletions: 1,
		Files: []*pb.WorkspaceDiffFile{{Path: "/private/absolute"}, {Path: "notes.md"}},
	})
	if handoff.GetToolCallsCompleted() != 10 || len(handoff.GetRecentToolSummaries()) != 8 ||
		!strings.Contains(handoff.GetLastAssistantExcerpt(), "partial") ||
		len(handoff.GetChangedFiles()) != 1 || handoff.GetChangedFiles()[0] != "notes.md" ||
		strings.Contains(handoff.String(), secret) || strings.Contains(handoff.String(), "never-copy-arguments") {
		t.Fatalf("unexpected handoff: %v", handoff)
	}
}

func TestRootUsageIsolation(t *testing.T) {
	root := &pb.UsageMetrics{ModelId: "root", ProviderId: "p", ContextUsedTokens: 8000, ContextWindowTokens: 128000, InputTokens: 50}
	child := &pb.UsageMetrics{ModelId: "child", ContextUsedTokens: 3000, ContextWindowTokens: 32000, InputTokens: 80, Complete: true}
	var o runOutcome
	report := func(u *pb.UsageMetrics, path ...string) {
		o.observe(&pb.RecordEnvelope{AgentPath: path, Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_USAGE_REPORTED, Usage: u}}})
	}
	report(child, "a")
	if o.usage != nil {
		t.Error("child created root usage")
	}
	report(root)
	report(child, "a", "b")
	if !proto.Equal(o.usage, root) {
		t.Errorf("root usage = %v", o.usage)
	}
	for _, next := range []*pb.UsageMetrics{{ModelId: "other", ContextUsedTokens: 200}, {ModelId: "root", ProviderId: "other", ContextWindowTokens: 2048}} {
		got := mergeUsage(root, next)
		if got.ContextUsedTokens != next.ContextUsedTokens || got.ContextWindowTokens != next.ContextWindowTokens || got.InputTokens != 50 {
			t.Errorf("stale context or lost tokens %v", got)
		}
	}
}
