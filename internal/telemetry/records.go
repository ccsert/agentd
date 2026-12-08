package telemetry

import (
	"context"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

type recordHook struct {
	provider *Provider
}

func (recordHook) Name() string { return "telemetry.otel" }

func (h recordHook) Process(ctx context.Context, env *agentdv1.RecordEnvelope) error {
	if env == nil {
		return nil
	}
	control := env.GetControlEvent()
	usage := control.GetUsage()
	usageReport := usage != nil && control.GetKind() == agentdv1.ControlEventKind_CONTROL_EVENT_KIND_USAGE_REPORTED
	p := h.provider
	if usageReport {
		p.mu.Lock()
		defer p.mu.Unlock()
	} else {
		p.mu.RLock()
		defer p.mu.RUnlock()
	}
	if p.closed {
		return nil
	}

	run := p.runs[runKey{runID: env.GetRunId(), streamID: env.GetStreamId()}]
	// The kernel publishes run.started before pumping records. Ignore usage
	// from completed attempts so a late replay cannot reset their high water marks.
	if usageReport && run != nil {
		if seq := env.GetSeq(); seq > 0 {
			if seq <= run.lastUsageSeq {
				return nil
			}
			run.lastUsageSeq = seq
		}
		p.instruments.recordUsage(ctx, run.usage.observe(usage), run.runtimeID, usage.GetSource())
	}

	redacted := attribute.Bool("redacted", env.GetRedacted())
	p.instruments.recordHandled.Add(ctx, 1, metric.WithAttributes(attribute.String("payload_type", payloadType(env)), redacted))
	name := recordEventName(env)
	if run == nil || name == "" {
		return nil
	}
	attrs := []attribute.KeyValue{redacted, attribute.Int64("seq", int64(env.GetSeq()))}
	if semantic := env.GetSemanticEvent(); semantic != nil {
		// Tool names are runtime-provided strings and are outside the kernel's text redaction.
		attrs = append(attrs, attribute.Bool("is_error", semantic.GetIsError()))
	}
	run.span.AddEvent(name, trace.WithAttributes(attrs...))
	return nil
}

func payloadType(env *agentdv1.RecordEnvelope) string {
	switch env.GetPayload().(type) {
	case *agentdv1.RecordEnvelope_ControlEvent:
		return "control_event"
	case *agentdv1.RecordEnvelope_SemanticEvent:
		return "semantic_event"
	case *agentdv1.RecordEnvelope_NativeFrame:
		return "native_frame"
	default:
		return "unknown"
	}
}

func recordEventName(env *agentdv1.RecordEnvelope) string {
	switch env.GetControlEvent().GetKind() {
	case agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED:
		return "turn.started"
	case agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED:
		return "turn.ended"
	case agentdv1.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED:
		return "interaction.requested"
	case agentdv1.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_RESOLVED:
		return "interaction.resolved"
	}
	switch env.GetSemanticEvent().GetKind() {
	case agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_STARTED:
		return "tool.started"
	case agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_COMPLETED:
		return "tool.completed"
	default:
		return ""
	}
}
