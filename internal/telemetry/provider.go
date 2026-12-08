// Package telemetry exports structural kernel telemetry through the EventBus and RecordHook SPIs.
package telemetry

import (
	"context"
	"errors"
	"sync"
	"time"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/spi"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

const scope = "agentd.dev/agentd"

// Provider owns the profile's private OpenTelemetry providers. Its zero value is disabled.
type Provider struct {
	tracing      *sdktrace.TracerProvider
	spanBatch    sdktrace.SpanProcessor
	metering     *sdkmetric.MeterProvider
	tracer       trace.Tracer
	instruments  instruments
	shutdownDone chan struct{}
	shutdownErr  error

	mu              sync.RWMutex
	closed          bool
	runs            map[runKey]*runSpan
	activeByRuntime map[string]int64
}

type runSpan struct {
	span         trace.Span
	startedAt    time.Time
	runtimeID    string
	lastUsageSeq uint64
	usage        usageTokens
}

// Setup creates a profile-scoped provider and enables OTLP/HTTP export when an endpoint is set.
func Setup(ctx context.Context, cfg config.TelemetryConfig, profile, machineID, appVersion string) (*Provider, error) {
	if !cfg.Enabled || cfg.OTLPEndpoint == "" {
		return SetupWithExporters(ctx, cfg, profile, machineID, appVersion, nil, nil)
	}
	spanExporter, reader, err := otlpExporters(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return SetupWithExporters(ctx, cfg, profile, machineID, appVersion, spanExporter, reader)
}

// SetupWithExporters takes ownership of the supplied exporter and reader when enabled.
// A nil exporter or reader leaves that signal without an export destination.
func SetupWithExporters(ctx context.Context, cfg config.TelemetryConfig, profile, machineID, appVersion string, exporter sdktrace.SpanExporter, reader sdkmetric.Reader) (*Provider, error) {
	if !cfg.Enabled {
		return &Provider{}, nil
	}
	service := cfg.ServiceName
	if service == "" {
		service = config.DefaultTelemetryServiceName
	}
	res := resource.NewSchemaless(
		attribute.String("service.name", service),
		attribute.String("service.version", appVersion),
		attribute.String("agentd.profile", profile),
		attribute.String("agentd.machine_id", machineID),
	)
	meterOptions := []sdkmetric.Option{sdkmetric.WithResource(res)}
	if reader != nil {
		meterOptions = append(meterOptions, sdkmetric.WithReader(reader))
	}
	metering := sdkmetric.NewMeterProvider(meterOptions...)
	metrics, err := newInstruments(metering.Meter(scope))
	if err != nil {
		if exporter != nil {
			err = errors.Join(err, exporter.Shutdown(ctx))
		}
		return nil, errors.Join(err, metering.Shutdown(ctx))
	}

	traceOptions := []sdktrace.TracerProviderOption{sdktrace.WithResource(res)}
	var batch sdktrace.SpanProcessor
	if exporter != nil {
		batch = sdktrace.NewBatchSpanProcessor(exporter)
		traceOptions = append(traceOptions, sdktrace.WithSpanProcessor(batch))
	}
	tracing := sdktrace.NewTracerProvider(traceOptions...)
	return &Provider{
		tracing:         tracing,
		spanBatch:       batch,
		metering:        metering,
		tracer:          tracing.Tracer(scope),
		instruments:     metrics,
		shutdownDone:    make(chan struct{}),
		runs:            make(map[runKey]*runSpan),
		activeByRuntime: make(map[string]int64),
	}, nil
}

// Attach subscribes the provider to bus. Call once per bus during composition.
func (p *Provider) Attach(bus spi.EventBus) {
	if bus != nil {
		if handler := p.EventHandler(); handler != nil {
			bus.Subscribe(handler)
		}
	}
}

// EventHandler returns the lifecycle subscriber for an enabled provider.
func (p *Provider) EventHandler() spi.EventHandler {
	if p.tracing == nil {
		return nil
	}
	return p.HandleEvent
}

// RecordHook returns the post-redaction record observer for an enabled provider.
func (p *Provider) RecordHook() spi.RecordHook {
	if p.tracing == nil {
		return nil
	}
	return recordHook{provider: p}
}

// Shutdown stops accepting observations, ends outstanding spans and drains both SDKs.
func (p *Provider) Shutdown(ctx context.Context) error {
	if p.tracing == nil {
		return nil
	}
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		select {
		case <-p.shutdownDone:
			return p.shutdownErr
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	p.closed = true
	runs, active := p.runs, p.activeByRuntime
	p.runs, p.activeByRuntime = nil, nil
	p.mu.Unlock()

	for _, run := range runs {
		run.span.SetStatus(codes.Error, "daemon shutdown")
		run.span.End()
	}
	for runtimeID, count := range active {
		p.instruments.runActive.Add(ctx, -count, runtimeAttributes(runtimeID))
	}

	// The tracer provider can skip processor shutdown when ctx is already
	// canceled. Stop the batch worker explicitly so it always releases its queue.
	var batchErr error
	if p.spanBatch != nil {
		batchErr = p.spanBatch.Shutdown(ctx)
	}
	p.shutdownErr = errors.Join(batchErr, p.tracing.Shutdown(ctx), p.metering.Shutdown(ctx))
	close(p.shutdownDone)
	return p.shutdownErr
}
