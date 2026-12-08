package telemetry_test

import (
	"testing"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/telemetry"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func TestUsageCounters(t *testing.T) {
	ctx := t.Context()
	reader := sdkmetric.NewManualReader()
	provider, err := telemetry.SetupWithExporters(ctx, config.TelemetryConfig{Enabled: true}, "", "", "", nil, reader)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = provider.Shutdown(ctx) }()
	hook := provider.RecordHook()
	start := func(stream, runtime string) {
		provider.HandleEvent(ctx, spi.Event{Kind: spi.EventRunStarted, RunID: "run", StreamID: stream, RuntimeID: runtime})
	}
	report := func(stream string, seq uint64, usage *pb.UsageMetrics) {
		t.Helper()
		if err := hook.Process(ctx, &pb.RecordEnvelope{
			RunId: "run", StreamId: stream, Seq: seq,
			Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
				Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_USAGE_REPORTED, Usage: usage,
			}},
		}); err != nil {
			t.Fatal(err)
		}
	}
	const cumulative = pb.UsageScope_USAGE_SCOPE_CUMULATIVE
	const delta = pb.UsageScope_USAGE_SCOPE_DELTA
	const runtimeSource = pb.UsageSource_USAGE_SOURCE_RUNTIME_REPORTED
	const gatewaySource = pb.UsageSource_USAGE_SOURCE_GATEWAY_AUTHORITATIVE
	runtime := attribute.String("runtime_id", "runtime")
	reported := attribute.String("usage_source", runtimeSource.String())
	authoritative := attribute.String("usage_source", gatewaySource.String())

	start("first", "runtime")
	report("first", 1, &pb.UsageMetrics{Source: runtimeSource, Scope: cumulative,
		InputTokens: 100, OutputTokens: 50, CacheReadTokens: 12, CacheWriteTokens: 4, ReasoningTokens: 10})
	report("first", 3, &pb.UsageMetrics{Source: runtimeSource, Scope: cumulative,
		InputTokens: 250, OutputTokens: 120, CacheReadTokens: 24, CacheWriteTokens: 8, ReasoningTokens: 30})
	report("first", 3, &pb.UsageMetrics{Source: runtimeSource, Scope: delta, InputTokens: 1000, ReasoningTokens: 1000})
	report("first", 2, &pb.UsageMetrics{Source: runtimeSource, Scope: cumulative, OutputTokens: 1000})
	report("first", 4, &pb.UsageMetrics{Source: runtimeSource, InputTokens: 150, OutputTokens: 30, ReasoningTokens: 5})
	checkTotals := func(metrics map[string]metricdata.Metrics, totals [5]int64, attrs ...attribute.KeyValue) {
		t.Helper()
		for i, name := range []string{"input", "output", "cache_read", "cache_write", "reasoning"} {
			checkSum(t, metrics["agentd.tokens."+name], totals[i], attrs...)
		}
	}
	checkTotals(collectMetrics(t, reader), [5]int64{250, 120, 24, 8, 30}, runtime, reported)

	report("first", 5, &pb.UsageMetrics{Source: gatewaySource, Scope: delta,
		InputTokens: 30, OutputTokens: 10, CacheReadTokens: 2, CacheWriteTokens: 1, ReasoningTokens: 3})
	report("first", 6, &pb.UsageMetrics{Source: gatewaySource, Scope: cumulative,
		InputTokens: 280, OutputTokens: 135, CacheReadTokens: 26, CacheWriteTokens: 9, ReasoningTokens: 34})
	// An overlapping attempt starts its own high water marks at zero.
	start("second", "runtime")
	report("second", 1, &pb.UsageMetrics{Source: gatewaySource, Scope: cumulative,
		InputTokens: 20, OutputTokens: 15, CacheReadTokens: 2, CacheWriteTokens: 1, ReasoningTokens: 5})
	// Zero sequences are unsequenced and distinct delta reports must count.
	start("unsequenced", "")
	for range 2 {
		report("unsequenced", 0, &pb.UsageMetrics{Source: gatewaySource, Scope: delta, ReasoningTokens: 2})
	}
	provider.HandleEvent(ctx, spi.Event{Kind: spi.EventRunCompleted, RunID: "run", StreamID: "first", RuntimeID: "runtime"})
	report("first", 1, &pb.UsageMetrics{Source: runtimeSource, Scope: cumulative, InputTokens: 100})
	metrics := collectMetrics(t, reader)
	checkTotals(metrics, [5]int64{250, 120, 24, 8, 30}, runtime, reported)
	checkTotals(metrics, [5]int64{50, 30, 4, 2, 9}, runtime, authoritative)
	checkSum(t, metrics["agentd.tokens.reasoning"], 4, authoritative)
}
