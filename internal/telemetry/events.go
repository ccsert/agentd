package telemetry

import (
	"context"
	"time"

	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

// Stream identity keeps a delayed completion from ending a newer attempt with the same run ID.
type runKey struct {
	runID    string
	streamID string
}

// HandleEvent records lifecycle telemetry using only identifiers and typed run state.
func (p *Provider) HandleEvent(ctx context.Context, event spi.Event) {
	if p.tracing == nil || event.Kind == spi.EventRecordAppended {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return
	}
	if event.OccurredAt.IsZero() {
		event.OccurredAt = time.Now()
	}
	switch event.Kind {
	case spi.EventRunStarted:
		p.startRun(ctx, event)
	case spi.EventRunCompleted:
		p.completeRun(ctx, event)
	case spi.EventCommandAcked:
		p.instruments.commandAcked.Add(ctx, 1, runtimeAttributes(event.RuntimeID))
	}
}

func (p *Provider) startRun(ctx context.Context, event spi.Event) {
	key := runKey{runID: event.RunID, streamID: event.StreamID}
	if _, exists := p.runs[key]; exists {
		return
	}
	_, span := p.tracer.Start(ctx, "agentd.run", trace.WithNewRoot(), trace.WithTimestamp(event.OccurredAt), trace.WithAttributes(
		attribute.String("agentd.run_id", event.RunID),
		attribute.String("agentd.session_id", event.SessionID),
		attribute.String("agentd.stream_id", event.StreamID),
		attribute.String("agentd.runtime_id", event.RuntimeID),
	))
	p.runs[key] = &runSpan{span: span, startedAt: event.OccurredAt, runtimeID: event.RuntimeID}
	p.activeByRuntime[event.RuntimeID]++
	attrs := runtimeAttributes(event.RuntimeID)
	p.instruments.runStarted.Add(ctx, 1, attrs)
	p.instruments.runActive.Add(ctx, 1, attrs)
}

func (p *Provider) completeRun(ctx context.Context, event spi.Event) {
	state := event.State.String()
	attrs := metric.WithAttributes(attribute.String("runtime_id", event.RuntimeID), attribute.String("run_state", state))
	p.instruments.runCompleted.Add(ctx, 1, attrs)

	key := runKey{runID: event.RunID, streamID: event.StreamID}
	run, active := p.runs[key]
	if !active {
		// Startup reconciliation can publish a completion for a run started by a previous process.
		return
	}
	delete(p.runs, key)
	p.activeByRuntime[event.RuntimeID]--
	if p.activeByRuntime[event.RuntimeID] == 0 {
		delete(p.activeByRuntime, event.RuntimeID)
	}
	p.instruments.runActive.Add(ctx, -1, runtimeAttributes(event.RuntimeID))
	end := event.OccurredAt
	if end.Before(run.startedAt) {
		end = run.startedAt
	}
	p.instruments.runDuration.Record(ctx, end.Sub(run.startedAt).Seconds(), attrs)
	run.span.SetAttributes(attribute.String("agentd.run_state", state))
	switch event.State {
	case agentdv1.RunState_RUN_STATE_FAILED, agentdv1.RunState_RUN_STATE_UNKNOWN_RECONCILING:
		run.span.SetStatus(codes.Error, "")
	case agentdv1.RunState_RUN_STATE_SUCCEEDED:
		run.span.SetStatus(codes.Ok, "")
	}
	run.span.End(trace.WithTimestamp(end))
}
