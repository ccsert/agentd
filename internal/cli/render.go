package cli

import (
	"fmt"
	"io"
	"strings"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/vault"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

var wireJSON = protojson.MarshalOptions{UseProtoNames: true}

func writeProtoLine(out io.Writer, msg proto.Message) error {
	data, err := wireJSON.Marshal(msg)
	if err != nil {
		return err
	}
	_, err = out.Write(append(data, '\n'))
	return err
}

func writeRunHeader(out io.Writer, started *agentdv1.StartRunResponse) error {
	_, err := fmt.Fprintf(out, "run_id=%s session_id=%s stream_id=%s\n", started.GetRunId(), started.GetSessionId(), started.GetStreamId())
	return err
}

func failureLabel(failure *agentdv1.FailureDetail) string {
	if failure.GetMessage() == "" {
		return failure.GetCode().String()
	}
	return failure.GetCode().String() + ": " + failure.GetMessage()
}

type recordRenderer struct {
	out         io.Writer
	jsonOut     bool
	inline      agentdv1.SemanticEventKind
	revealVault *config.Config
}

func (r *recordRenderer) record(rec *agentdv1.RecordEnvelope) error {
	if r.revealVault != nil {
		rec = proto.CloneOf(rec)
		if err := revealRecordSecrets(*r.revealVault, rec); err != nil {
			return err
		}
	}
	if r.jsonOut {
		return writeProtoLine(r.out, rec)
	}
	switch payload := rec.GetPayload().(type) {
	case *agentdv1.RecordEnvelope_SemanticEvent:
		return r.semantic(payload.SemanticEvent)
	case *agentdv1.RecordEnvelope_ControlEvent:
		return r.control(payload.ControlEvent, rec.GetTurnId())
	default:
		return nil
	}
}

func revealRecordSecrets(cfg config.Config, rec *agentdv1.RecordEnvelope) error {
	var fields []*string
	switch payload := rec.GetPayload().(type) {
	case *agentdv1.RecordEnvelope_SemanticEvent:
		if event := payload.SemanticEvent; event != nil {
			fields = []*string{&event.Text, &event.ArgumentsJson, &event.ResultJson}
		}
	case *agentdv1.RecordEnvelope_ControlEvent:
		if event := payload.ControlEvent; event != nil {
			fields = []*string{&event.Message}
			if failure := event.GetFailure(); failure != nil {
				fields = append(fields, &failure.Message)
			}
			if interaction := event.GetInteraction(); interaction != nil {
				fields = append(fields, &interaction.Prompt)
			}
		}
	case *agentdv1.RecordEnvelope_NativeFrame:
		if frame := payload.NativeFrame; frame != nil {
			fields = []*string{&frame.RawJson}
		}
	}
	for _, field := range fields {
		revealed, _, err := vault.RevealText(cfg, *field)
		if err != nil {
			return fmt.Errorf("reveal secrets in record: %w", err)
		}
		*field = revealed
	}
	return nil
}

func (r *recordRenderer) semantic(event *agentdv1.SemanticEvent) error {
	switch event.GetKind() {
	case agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA,
		agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_REASONING_DELTA:
		return r.delta(event.GetKind(), event.GetText())
	case agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_STARTED:
		return r.line("[tool started] %s", toolLabel(event))
	case agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_COMPLETED:
		outcome := "completed"
		if event.GetIsError() {
			outcome = "failed"
		}
		return r.line("[tool %s] %s", outcome, toolLabel(event))
	default:
		return nil
	}
}

func toolLabel(event *agentdv1.SemanticEvent) string {
	switch {
	case event.GetToolName() == "":
		return event.GetToolCallId()
	case event.GetToolCallId() == "":
		return event.GetToolName()
	default:
		return fmt.Sprintf("%s (%s)", event.GetToolName(), event.GetToolCallId())
	}
}

func (r *recordRenderer) control(event *agentdv1.ControlEvent, turnID string) error {
	switch event.GetKind() {
	case agentdv1.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED:
		req := event.GetInteraction()
		if req == nil {
			return nil
		}
		options := ""
		if len(req.GetOptions()) > 0 {
			options = " (options: " + strings.Join(req.GetOptions(), ", ") + ")"
		}
		return r.line("[%s request_id=%s] %s%s", req.GetKind(), req.GetRequestId(), req.GetPrompt(), options)
	case agentdv1.ControlEventKind_CONTROL_EVENT_KIND_USAGE_REPORTED:
		u := event.GetUsage()
		if u == nil {
			return nil
		}
		return r.line("[usage] input=%d output=%d cache_read=%d cache_write=%d estimated_cost_usd=%g",
			u.GetInputTokens(), u.GetOutputTokens(), u.GetCacheReadTokens(), u.GetCacheWriteTokens(), u.GetEstimatedCostUsd())
	case agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED:
		label := "[turn ended]"
		if turnID != "" {
			label += " " + turnID
		}
		return r.outcome(label, event.GetFailure())
	case agentdv1.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL:
		state := strings.TrimPrefix(event.GetRunState().String(), "RUN_STATE_")
		cleanup := strings.TrimPrefix(event.GetCleanupState().String(), "CLEANUP_STATE_")
		return r.outcome(fmt.Sprintf("[run ended] %s cleanup=%s", state, cleanup), event.GetFailure())
	default:
		return nil
	}
}

func (r *recordRenderer) outcome(label string, failure *agentdv1.FailureDetail) error {
	if failure != nil {
		label += " " + failureLabel(failure)
	}
	return r.line("%s", label)
}

func (r *recordRenderer) delta(kind agentdv1.SemanticEventKind, s string) error {
	if s == "" {
		return nil
	}
	if r.inline != kind {
		if err := r.finishLine(); err != nil {
			return err
		}
		if kind == agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_REASONING_DELTA {
			s = "[reasoning] " + s
		}
	}
	if _, err := io.WriteString(r.out, s); err != nil {
		return err
	}
	r.inline = kind
	if strings.HasSuffix(s, "\n") {
		r.inline = 0
	}
	return nil
}

func (r *recordRenderer) line(format string, args ...any) error {
	if err := r.finishLine(); err != nil {
		return err
	}
	_, err := fmt.Fprintf(r.out, format+"\n", args...)
	return err
}

func (r *recordRenderer) finishLine() error {
	if r.inline == 0 {
		return nil
	}
	r.inline = 0
	_, err := io.WriteString(r.out, "\n")
	return err
}
