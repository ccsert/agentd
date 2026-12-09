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
	ui          terminalUI
	afterBlock  func() error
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
		return r.tool(cyan, "▸", "[tool started]", "[工具已启动]", event)
	case agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_COMPLETED:
		if event.GetIsError() {
			return r.tool(red, "✖", "[tool failed]", "[工具失败]", event)
		}
		return r.tool(green, "✓", "[tool completed]", "[工具已完成]", event)
	default:
		return nil
	}
}

func (r *recordRenderer) tool(style uiStyle, mark, en, zh string, event *agentdv1.SemanticEvent) error {
	label := r.ui.text(en, zh)
	if r.ui.interactive {
		label = mark + " " + strings.Trim(label, "[]")
	}
	name := r.ui.paint(bold, textCell(toolLabel(event)))
	return r.line("%s %s", r.ui.paint(style, label), name)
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
	case agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED:
		if r.ui.interactive {
			return r.line("%s %s", r.ui.paint(cyan, r.ui.text("◉ Turn started", "◉ 轮次开始")), r.ui.paint(dim, textCell(turnID)))
		}
		return nil
	case agentdv1.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED:
		req := event.GetInteraction()
		if req == nil {
			return nil
		}
		options := ""
		if len(req.GetOptions()) > 0 {
			options = r.ui.text(" (options: ", "（选项：") + textCell(strings.Join(req.GetOptions(), ", ")) + r.ui.text(")", "）")
		}
		prompt := plainTerminalText(req.GetPrompt())
		id := textCell(req.GetRequestId())
		if !r.ui.interactive {
			return r.line("[%s request_id=%s] %s%s", textCell(req.GetKind()), id, prompt, options)
		}
		title := r.ui.paint(yellow, r.ui.text("◆ Interaction requested", "◆ 等待交互"))
		approve := r.ui.paint(bold, "/answer "+id+" approve")
		deny := r.ui.paint(bold, "/answer "+id+" deny")
		return r.block("%s  %s\n  %s%s\n  %s\n    %s\n    %s", title, r.ui.paint(dim, "request_id="+id), prompt, options,
			r.ui.text("Reply in chat:", "在聊天中回复："), approve, deny)
	case agentdv1.ControlEventKind_CONTROL_EVENT_KIND_USAGE_REPORTED:
		u := event.GetUsage()
		if u == nil {
			return nil
		}
		format := r.ui.text("[usage] input=%d output=%d cache_read=%d cache_write=%d estimated_cost_usd=%g",
			"[用量] 输入=%d 输出=%d 缓存读取=%d 缓存写入=%d 预估费用（美元）=%g")
		if r.ui.interactive {
			format = r.ui.text("Tokens  in %d · out %d · cache read %d / write %d · estimated $%g",
				"Token  输入 %d · 输出 %d · 缓存读取 %d / 写入 %d · 预估 $%g")
		}
		summary := fmt.Sprintf(format, u.GetInputTokens(), u.GetOutputTokens(), u.GetCacheReadTokens(),
			u.GetCacheWriteTokens(), u.GetEstimatedCostUsd())
		summary = r.ui.paint(dim, summary)
		if ctx := r.ui.contextOccupancy(u, "/"); ctx != "" {
			summary += r.ui.text(" · ctx ", " · 上下文 ") + ctx
		}
		return r.line("%s", summary)
	case agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED:
		label := r.ui.text("[turn ended]", "[轮次结束]")
		if turnID != "" {
			label += " " + r.ui.paint(dim, textCell(turnID))
		}
		if r.ui.interactive {
			state := event.GetRunState()
			if state != agentdv1.RunState_RUN_STATE_UNSPECIFIED {
				label += "  " + r.ui.status(strings.TrimPrefix(state.String(), "RUN_STATE_"))
			}
		}
		if err := r.outcome(label, event.GetFailure()); err != nil {
			return err
		}
		return r.redraw()
	case agentdv1.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL:
		state := r.ui.status(strings.TrimPrefix(event.GetRunState().String(), "RUN_STATE_"))
		cleanup := strings.TrimPrefix(event.GetCleanupState().String(), "CLEANUP_STATE_")
		return r.outcome(fmt.Sprintf(r.ui.text("[run ended] %s cleanup=%s", "[任务结束] %s 清理=%s"),
			state, r.ui.paint(dim, cleanup)), event.GetFailure())
	default:
		return nil
	}
}

func (r *recordRenderer) block(format string, args ...any) error {
	if err := r.line(format, args...); err != nil {
		return err
	}
	return r.redraw()
}

func (r *recordRenderer) redraw() error {
	if r.afterBlock != nil {
		return r.afterBlock()
	}
	return nil
}

func (r *recordRenderer) outcome(label string, failure *agentdv1.FailureDetail) error {
	if failure != nil {
		label += " " + r.ui.status(failure.GetCode().String())
		if message := failure.GetMessage(); message != "" {
			label += ": " + plainTerminalText(message)
		}
	}
	return r.line("%s", label)
}

func (r *recordRenderer) delta(kind agentdv1.SemanticEventKind, s string) error {
	s = plainTerminalText(s)
	if s == "" {
		return nil
	}
	if r.inline != kind {
		if err := r.finishLine(); err != nil {
			return err
		}
		if kind == agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_REASONING_DELTA {
			label := r.ui.text("[reasoning] ", "[思考] ")
			if r.ui.interactive {
				label = r.ui.text("💭 thinking  ", "💭 思考  ")
			}
			s = label + s
		}
	}
	raw := s
	if kind == agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_REASONING_DELTA {
		s = r.ui.paint(dim, s)
	}
	if _, err := io.WriteString(r.out, s); err != nil {
		return err
	}
	r.inline = kind
	if strings.HasSuffix(raw, "\n") {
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
