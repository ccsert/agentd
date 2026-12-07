package main

import (
	"bufio"
	"strings"
	"testing"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestNDJSONProjection(t *testing.T) {
	child := ` {"kind":"frame","seq":27,"sessionId":"native-child","agentPath":["call-7"],"spanId":"child-turn","body":{"type":"chunk","native":{"extra":[1,2]},"events":[{"kind":"text_delta","text":"你好"},{"kind":"reasoning","content":{"kind":"text","text":"thinking"}},{"kind":"future_event"}]}} ` + "\r"
	root := `{"kind":"frame","seq":28,"sessionId":"native-root","agentPath":[],"spanId":"root-turn","body":{"type":"result","native":{"unknown":true},"events":[{"kind":"turn_active","inputId":"in-1"},{"kind":"turn_ended","inputId":"in-1","outcome":{"kind":"completed"}}]}}`
	request := `{"kind":"request","sessionId":"native-root","body":{"type":"prompt","future":7}}`
	malformed := `{broken json`
	var got []*agentdv1.RecordEnvelope
	scanner := bufio.NewScanner(strings.NewReader(strings.Join([]string{child, root, request, malformed}, "\n")))
	if err := scanRecords(scanner, func(rec *agentdv1.RecordEnvelope) { got = append(got, rec) }); err != nil {
		t.Fatal(err)
	}
	if len(got) != 8 {
		t.Fatalf("records = %d, want 8: %v", len(got), got)
	}
	for i, want := range map[int]string{0: child, 3: root, 6: request, 7: malformed} {
		frame := got[i].GetNativeFrame()
		if frame.GetRawJson() != want || frame.GetDirection() != agentdv1.FrameDirection_FRAME_DIRECTION_INBOUND || frame.GetTruncated() {
			t.Errorf("raw record %d changed: %v", i, frame)
		}
	}
	for _, rec := range got[:3] {
		if rec.GetNativeSessionId() != "native-child" || rec.GetSpanId() != "child-turn" ||
			len(rec.GetAgentPath()) != 1 || rec.GetAgentPath()[0] != "call-7" {
			t.Errorf("lost child attribution: %v", rec)
		}
	}
	if text := got[1].GetSemanticEvent(); text.GetKind() != agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA || text.GetText() != "你好" {
		t.Errorf("text projection: %v", text)
	}
	if reasoning := got[2].GetSemanticEvent(); reasoning.GetKind() != agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_REASONING_DELTA || reasoning.GetText() != "thinking" {
		t.Errorf("reasoning projection: %v", reasoning)
	}
	if start := got[4].GetControlEvent(); start.GetKind() != agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED || start.GetInputId() != "in-1" {
		t.Errorf("start projection: %v", start)
	}
	if end := got[5].GetControlEvent(); end.GetKind() != agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED ||
		end.GetRunState() != agentdv1.RunState_RUN_STATE_SUCCEEDED || got[5].GetTurnId() != "root-turn" {
		t.Errorf("end projection: %v", got[5])
	}
	if got[7].GetNativeFrame().GetFrameType() != "unparsed" {
		t.Errorf("malformed frame lost classification: %v", got[7])
	}
}

func TestOversizeNDJSONReportsReadFailure(t *testing.T) {
	line := strings.Repeat("x", 1<<20) + "\n"
	if err := scanRecords(bufio.NewScanner(strings.NewReader(line)), func(rec *agentdv1.RecordEnvelope) {
		t.Errorf("unexpected partial record: %v", rec)
	}); err == nil {
		t.Fatal("expected an explicit read failure for oversized output")
	}
}
