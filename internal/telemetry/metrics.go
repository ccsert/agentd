package telemetry

import (
	"context"
	"fmt"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

type instruments struct {
	runStarted    metric.Int64Counter
	runCompleted  metric.Int64Counter
	runActive     metric.Int64UpDownCounter
	runDuration   metric.Float64Histogram
	commandAcked  metric.Int64Counter
	recordHandled metric.Int64Counter
	tokenInput    metric.Int64Counter
	tokenOutput   metric.Int64Counter
	tokenRead     metric.Int64Counter
	tokenWrite    metric.Int64Counter
}

func newInstruments(meter metric.Meter) (instruments, error) {
	var m instruments
	for _, counter := range []struct {
		name string
		dest *metric.Int64Counter
	}{
		{"agentd.runs.started", &m.runStarted},
		{"agentd.runs.completed", &m.runCompleted},
		{"agentd.commands.acked", &m.commandAcked},
		{"agentd.records.processed", &m.recordHandled},
		{"agentd.tokens.input", &m.tokenInput},
		{"agentd.tokens.output", &m.tokenOutput},
		{"agentd.tokens.cache_read", &m.tokenRead},
		{"agentd.tokens.cache_write", &m.tokenWrite},
	} {
		instrument, err := meter.Int64Counter(counter.name)
		if err != nil {
			return instruments{}, fmt.Errorf("create counter %s: %w", counter.name, err)
		}
		*counter.dest = instrument
	}
	var err error
	m.runActive, err = meter.Int64UpDownCounter("agentd.runs.active")
	if err != nil {
		return instruments{}, fmt.Errorf("create active runs counter: %w", err)
	}
	m.runDuration, err = meter.Float64Histogram("agentd.runs.duration_seconds", metric.WithUnit("s"))
	if err != nil {
		return instruments{}, fmt.Errorf("create run duration histogram: %w", err)
	}
	return m, nil
}

func runtimeAttributes(runtimeID string) metric.MeasurementOption {
	return metric.WithAttributes(attribute.String("runtime_id", runtimeID))
}

func (m instruments) recordUsage(ctx context.Context, usage *agentdv1.UsageMetrics) {
	for _, measurement := range []struct {
		counter metric.Int64Counter
		value   int64
	}{
		{m.tokenInput, usage.GetInputTokens()},
		{m.tokenOutput, usage.GetOutputTokens()},
		{m.tokenRead, usage.GetCacheReadTokens()},
		{m.tokenWrite, usage.GetCacheWriteTokens()},
	} {
		if measurement.value > 0 {
			measurement.counter.Add(ctx, measurement.value)
		}
	}
}
