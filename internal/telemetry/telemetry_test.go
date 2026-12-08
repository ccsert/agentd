package telemetry_test

import (
	"context"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/events"
	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/store/sqlite"
	"agentd.dev/agentd/internal/telemetry"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func TestDisabled(t *testing.T) {
	var requests atomic.Int32
	collector := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		requests.Add(1)
	}))
	defer collector.Close()
	provider, err := telemetry.Setup(t.Context(), config.TelemetryConfig{
		OTLPEndpoint: collector.URL, OTLPInsecure: true,
	}, "profile", "machine", "version")
	if err != nil {
		t.Fatal(err)
	}
	if provider.RecordHook() != nil || provider.EventHandler() != nil {
		t.Fatal("disabled provider exposes observers")
	}
	bus := events.NewBus()
	provider.Attach(bus)
	bus.Publish(t.Context(), spi.Event{Kind: spi.EventRunStarted, RunID: "run"})
	bus.Publish(t.Context(), spi.Event{Kind: spi.EventRunCompleted, RunID: "run"})
	if err := provider.Shutdown(t.Context()); err != nil || requests.Load() != 0 {
		t.Fatalf("disabled shutdown: %v, %d HTTP requests", err, requests.Load())
	}
}

func TestKernelTelemetry(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	exporter := &retainingExporter{tracetest.NewInMemoryExporter()}
	reader := sdkmetric.NewManualReader()
	provider, err := telemetry.SetupWithExporters(ctx, config.TelemetryConfig{Enabled: true},
		"test-profile", "test-machine", "0.4.0-test", exporter, reader)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = provider.Shutdown(ctx) }()
	hook := provider.RecordHook()
	if hook == nil || hook.Name() != "telemetry.otel" {
		t.Fatalf("record hook = %v", hook)
	}
	store, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close() }()

	bus := events.NewBus()
	provider.Attach(bus)
	completed := make(chan spi.Event, 1)
	bus.Subscribe(func(_ context.Context, event spi.Event) {
		if event.Kind == spi.EventRunCompleted {
			completed <- event
		}
	})
	driver := &testDriver{records: make(chan *agentdv1.RecordEnvelope, 16)}
	runtimes := spi.NewRuntimeRegistry()
	runtimes.MustRegister(driver)
	kernel := core.NewKernel(runtimes, nil, store, bus, hook)
	defer func() { _ = kernel.Shutdown(ctx) }()

	const secret = "registered-test-secret-42"
	const prompt = "private initial prompt"
	const toolName = "private-runtime-tool-name"
	start, err := kernel.StartRun(ctx, &agentdv1.RunSpec{
		RunId: "run", SessionId: "session", RuntimeId: driver.ID(), Prompt: prompt,
		RunCredentials: map[string]string{"credential": secret},
	}, 0)
	if err != nil {
		t.Fatal(err)
	}
	result, err := kernel.DeliverInput(ctx, start.GetRunId(), "command", nil, &agentdv1.DeliverInputCommand{})
	if err != nil || !result.GetAccepted() {
		t.Fatalf("deliver input: %v, %v", result, err)
	}
	control := func(event *agentdv1.ControlEvent) {
		driver.records <- &agentdv1.RecordEnvelope{Payload: &agentdv1.RecordEnvelope_ControlEvent{ControlEvent: event}}
	}
	semantic := func(event *agentdv1.SemanticEvent) {
		driver.records <- &agentdv1.RecordEnvelope{Payload: &agentdv1.RecordEnvelope_SemanticEvent{SemanticEvent: event}}
	}
	control(&agentdv1.ControlEvent{Kind: agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED})
	semantic(&agentdv1.SemanticEvent{
		Kind: agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA, Text: "private reply " + secret,
	})
	semantic(&agentdv1.SemanticEvent{
		Kind: agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_STARTED, ToolName: toolName,
		ArgumentsJson: fmt.Sprintf(`{"input":%q}`, secret),
	})
	semantic(&agentdv1.SemanticEvent{
		Kind: agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_COMPLETED, ToolName: toolName,
		ResultJson: fmt.Sprintf(`{"output":%q}`, secret), IsError: true,
	})
	control(&agentdv1.ControlEvent{
		Kind:        agentdv1.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED,
		Interaction: &agentdv1.InteractionRequest{Prompt: prompt, Options: []string{secret}},
	})
	control(&agentdv1.ControlEvent{Kind: agentdv1.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_RESOLVED})
	driver.records <- &agentdv1.RecordEnvelope{Payload: &agentdv1.RecordEnvelope_NativeFrame{
		NativeFrame: &agentdv1.NativeFrame{RawJson: fmt.Sprintf(`{"frame":%q}`, secret)},
	}}
	control(&agentdv1.ControlEvent{
		Kind:  agentdv1.ControlEventKind_CONTROL_EVENT_KIND_USAGE_REPORTED,
		Usage: &agentdv1.UsageMetrics{InputTokens: 100, OutputTokens: 42, CacheReadTokens: 6, CacheWriteTokens: 3},
	})
	control(&agentdv1.ControlEvent{Kind: agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED})
	control(&agentdv1.ControlEvent{
		Kind: agentdv1.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL, RunState: agentdv1.RunState_RUN_STATE_SUCCEEDED,
	})
	select {
	case ev := <-completed:
		if ev.State != agentdv1.RunState_RUN_STATE_SUCCEEDED {
			t.Fatalf("run completed as %s", ev.State)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	metrics := collectMetrics(t, reader)
	runtime := attribute.String("runtime_id", driver.ID())
	state := attribute.String("run_state", "RUN_STATE_SUCCEEDED")
	checkSum(t, metrics["agentd.runs.started"], 1, runtime)
	checkSum(t, metrics["agentd.runs.completed"], 1, runtime, state)
	checkSum(t, metrics["agentd.runs.active"], 0, runtime)
	checkSum(t, metrics["agentd.commands.acked"], 1, runtime)
	checkSum(t, metrics["agentd.records.processed"], 1, attribute.String("payload_type", "semantic_event"), attribute.Bool("redacted", false))
	checkSum(t, metrics["agentd.records.processed"], 3, attribute.String("payload_type", "semantic_event"), attribute.Bool("redacted", true))
	checkSum(t, metrics["agentd.records.processed"], 5, attribute.String("payload_type", "control_event"), attribute.Bool("redacted", false))
	checkSum(t, metrics["agentd.records.processed"], 1, attribute.String("payload_type", "control_event"), attribute.Bool("redacted", true))
	checkSum(t, metrics["agentd.records.processed"], 1, attribute.String("payload_type", "native_frame"), attribute.Bool("redacted", true))
	usageSource := attribute.String("usage_source", agentdv1.UsageSource_USAGE_SOURCE_UNSPECIFIED.String())
	checkSum(t, metrics["agentd.tokens.input"], 100, runtime, usageSource)
	checkSum(t, metrics["agentd.tokens.output"], 42, runtime, usageSource)
	checkSum(t, metrics["agentd.tokens.cache_read"], 6, runtime, usageSource)
	checkSum(t, metrics["agentd.tokens.cache_write"], 3, runtime, usageSource)
	duration, ok := metrics["agentd.runs.duration_seconds"].Data.(metricdata.Histogram[float64])
	attrs := attribute.NewSet(runtime, state)
	if !ok || len(duration.DataPoints) != 1 || duration.DataPoints[0].Count != 1 ||
		duration.DataPoints[0].Sum < 0 || !duration.DataPoints[0].Attributes.Equals(&attrs) {
		t.Fatalf("unexpected duration: %+v", duration)
	}

	if err := provider.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	spans := exporter.GetSpans()
	if len(spans) != 1 || spans[0].Name != "agentd.run" || spans[0].Status.Code != codes.Ok {
		t.Fatalf("unexpected spans: %+v", spans)
	}
	span := spans[0]
	if span.InstrumentationScope.Name != "agentd.dev/agentd" {
		t.Fatalf("span scope: %+v", span.InstrumentationScope)
	}
	checkAttributes(t, span.Attributes,
		attribute.String("agentd.run_id", "run"), attribute.String("agentd.session_id", "session"),
		attribute.String("agentd.stream_id", start.GetStreamId()), attribute.String("agentd.runtime_id", driver.ID()),
		attribute.String("agentd.run_state", "RUN_STATE_SUCCEEDED"),
	)
	checkAttributes(t, span.Resource.Attributes(),
		attribute.String("service.name", "agentd"), attribute.String("service.version", "0.4.0-test"),
		attribute.String("agentd.profile", "test-profile"), attribute.String("agentd.machine_id", "test-machine"),
	)
	var names []string
	for _, event := range span.Events {
		names = append(names, event.Name)
		if event.Name == "tool.started" {
			checkAttributes(t, event.Attributes, attribute.Bool("redacted", true), attribute.Int64("seq", 4), attribute.Bool("is_error", false))
		}
		if event.Name == "tool.completed" {
			checkAttributes(t, event.Attributes, attribute.Bool("redacted", true), attribute.Int64("seq", 5), attribute.Bool("is_error", true))
		}
	}
	if want := []string{"turn.started", "tool.started", "tool.completed", "interaction.requested", "interaction.resolved", "turn.ended"}; !slices.Equal(names, want) {
		t.Fatalf("span events = %v, want %v", names, want)
	}
	for _, raw := range []string{secret, prompt, toolName, "private reply", `{"input":`, `{"output":`, `{"frame":`} {
		if strings.Contains(fmt.Sprintf("%+v %+v", spans, metrics), raw) {
			t.Fatalf("telemetry includes raw data %q", raw)
		}
	}
}

func TestOTLPHTTPShutdown(t *testing.T) {
	type request struct {
		method, path, contentType string
		body                      []byte
	}
	posts := make(chan request, 8)
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, "read request", http.StatusBadRequest)
			return
		}
		posts <- request{r.Method, r.URL.Path, r.Header.Get("Content-Type"), body}
		w.Header().Set("Content-Type", "application/x-protobuf")
	}))
	defer collector.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if _, err := telemetry.Setup(ctx, config.TelemetryConfig{Enabled: true, OTLPEndpoint: collector.URL}, "profile", "machine", "version"); err == nil {
		t.Fatal("plaintext endpoint accepted without opt-in")
	}
	provider, err := telemetry.Setup(ctx, config.TelemetryConfig{
		Enabled: true, OTLPEndpoint: strings.TrimPrefix(collector.URL, "http://") + "/collector", OTLPInsecure: true,
		ServiceName: "otlp-test",
	}, "profile", "machine", "version")
	if err != nil {
		t.Fatal(err)
	}
	bus := events.NewBus()
	provider.Attach(bus)
	bus.Publish(ctx, spi.Event{Kind: spi.EventRunStarted, RunID: "run", RuntimeID: "runtime"})
	if err := provider.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	// A second shutdown neither re-exports nor attempts to close either SDK again.
	if err := provider.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	seen := make(map[string]string)
	for len(posts) > 0 {
		got := <-posts
		if got.method != http.MethodPost || got.contentType != "application/x-protobuf" || len(got.body) == 0 {
			t.Fatalf("unexpected OTLP request: %+v", got)
		}
		if _, duplicate := seen[got.path]; duplicate {
			t.Fatalf("duplicate export to %s", got.path)
		}
		seen[got.path] = string(got.body)
	}
	if len(seen) != 2 || !strings.Contains(seen["/collector/v1/traces"], "daemon shutdown") ||
		!strings.Contains(seen["/collector/v1/metrics"], "agentd.runs.started") {
		t.Fatalf("expected shutdown exports for traces and metrics, got paths %v", slices.Sorted(maps.Keys(seen)))
	}
}

func TestOverlappingRunAttempts(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	exporter := &retainingExporter{tracetest.NewInMemoryExporter()}
	reader := sdkmetric.NewManualReader()
	provider, err := telemetry.SetupWithExporters(ctx, config.TelemetryConfig{Enabled: true}, "", "", "", exporter, reader)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = provider.Shutdown(ctx) }()
	bus := events.NewBus()
	provider.Attach(bus)
	start := time.Now()
	old := spi.Event{Kind: spi.EventRunStarted, RunID: "run", StreamID: "old", RuntimeID: "runtime", OccurredAt: start}
	current := spi.Event{Kind: spi.EventRunStarted, RunID: "run", StreamID: "new", RuntimeID: "runtime", OccurredAt: start.Add(time.Second)}
	bus.Publish(ctx, old)
	bus.Publish(ctx, current)
	old.Kind, old.State, old.OccurredAt = spi.EventRunCompleted, agentdv1.RunState_RUN_STATE_FAILED, start.Add(2*time.Second)
	bus.Publish(ctx, old)
	checkSum(t, collectMetrics(t, reader)["agentd.runs.active"], 1, attribute.String("runtime_id", "runtime"))

	current.Kind, current.State, current.OccurredAt = spi.EventRunCompleted, agentdv1.RunState_RUN_STATE_UNKNOWN_RECONCILING, start.Add(4*time.Second)
	bus.Publish(ctx, current)
	metrics := collectMetrics(t, reader)
	checkSum(t, metrics["agentd.runs.active"], 0, attribute.String("runtime_id", "runtime"))
	if err := provider.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	spans := exporter.GetSpans()
	if len(spans) != 2 {
		t.Fatalf("overlapping runs: got %d spans", len(spans))
	}
	for i, want := range []struct {
		stream, state string
		duration      time.Duration
	}{
		{"old", "RUN_STATE_FAILED", 2 * time.Second},
		{"new", "RUN_STATE_UNKNOWN_RECONCILING", 3 * time.Second},
	} {
		span := spans[i]
		attrs := attribute.NewSet(span.Attributes...)
		stream, _ := attrs.Value("agentd.stream_id")
		state, _ := attrs.Value("agentd.run_state")
		if span.Status.Code != codes.Error || stream.AsString() != want.stream || state.AsString() != want.state ||
			span.EndTime.Sub(span.StartTime) != want.duration {
			t.Fatalf("unexpected span for %s: %+v", want.stream, span)
		}
	}
}

func collectMetrics(t *testing.T, reader *sdkmetric.ManualReader) map[string]metricdata.Metrics {
	t.Helper()
	var result metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &result); err != nil {
		t.Fatal(err)
	}
	if len(result.ScopeMetrics) != 1 || result.ScopeMetrics[0].Scope.Name != "agentd.dev/agentd" {
		t.Fatalf("unexpected metric scope: %+v", result.ScopeMetrics)
	}
	metrics := make(map[string]metricdata.Metrics)
	for _, m := range result.ScopeMetrics[0].Metrics {
		metrics[m.Name] = m
	}
	return metrics
}

func checkSum(t *testing.T, m metricdata.Metrics, expected int64, attrs ...attribute.KeyValue) {
	t.Helper()
	sum, ok := m.Data.(metricdata.Sum[int64])
	if !ok {
		t.Fatalf("expected an integer sum, got %+v", m)
	}
	want := attribute.NewSet(attrs...)
	for _, point := range sum.DataPoints {
		if point.Attributes.Equals(&want) {
			if point.Value != expected {
				t.Fatalf("%s(%v) = %d, want %d", m.Name, attrs, point.Value, expected)
			}
			return
		}
	}
	t.Fatalf("%s missing attributes %v", m.Name, attrs)
}

func checkAttributes(t *testing.T, attrs []attribute.KeyValue, expected ...attribute.KeyValue) {
	t.Helper()
	got, want := attribute.NewSet(attrs...), attribute.NewSet(expected...)
	if !got.Equals(&want) {
		t.Fatalf("attributes = %v, want %v", attrs, expected)
	}
}

type retainingExporter struct{ *tracetest.InMemoryExporter }

// The SDK's in-memory exporter resets its data during shutdown.
func (*retainingExporter) Shutdown(context.Context) error { return nil }

type testDriver struct {
	records chan *agentdv1.RecordEnvelope
}

func (*testDriver) ID() string { return "test-runtime" }
func (*testDriver) Family() agentdv1.ProtocolFamily {
	return agentdv1.ProtocolFamily_PROTOCOL_FAMILY_UNSPECIFIED
}
func (*testDriver) Source() string { return "builtin" }
func (*testDriver) Probe(context.Context, agentdv1.ProbeLevel) (*agentdv1.RuntimeDescriptor, error) {
	return &agentdv1.RuntimeDescriptor{}, nil
}
func (d *testDriver) OpenSession(context.Context, spi.OpenRequest) (spi.RuntimeSession, error) {
	return &testSession{d.records}, nil
}

type testSession struct {
	records <-chan *agentdv1.RecordEnvelope
}

func (*testSession) StreamID() string                                     { return "test-stream" }
func (*testSession) NativeSessionHandle() string                          { return "test-native" }
func (*testSession) EffectiveCapabilities() *agentdv1.RuntimeCapabilities { return nil }
func (s *testSession) Events() <-chan *agentdv1.RecordEnvelope            { return s.records }
func (*testSession) Deliver(context.Context, string, *agentdv1.ActorRef, *agentdv1.DeliverInputCommand) (*agentdv1.CommandResult, error) {
	return &agentdv1.CommandResult{Accepted: true}, nil
}
func (*testSession) Abort(context.Context, string) error    { return nil }
func (*testSession) Withdraw(context.Context, string) error { return nil }
func (*testSession) AnswerInteraction(context.Context, *agentdv1.AnswerInteractionCommand) error {
	return nil
}
func (*testSession) Close(context.Context, bool) agentdv1.CleanupState {
	return agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED
}
