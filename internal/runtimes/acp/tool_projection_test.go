package acp

import (
	"encoding/json"
	"strings"
	"testing"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	acpsdk "github.com/coder/acp-go-sdk"
)

func projectionSession() *acpSession {
	return &acpSession{nativeID: "root", records: newRecordStream("stream"), tools: make(map[toolKey]toolState), children: make(map[acpsdk.SessionId]childSession), wake: make(chan struct{}, 1)}
}

func sendNotification(t *testing.T, s *acpSession, method, raw string) {
	t.Helper()
	if _, err := s.handleClientRequest(t.Context(), method, json.RawMessage(raw)); err != nil {
		t.Fatal(err)
	}
}

func TestToolTerminalProjection(t *testing.T) {
	for _, status := range []string{"completed", "failed", "cancelled"} {
		t.Run(status, func(t *testing.T) {
			s := projectionSession()
			const start = `{"sessionId":"root","update":{"sessionUpdate":"tool_call","toolCallId":"id","title":"read","status":"in_progress"}}`
			last := `{"sessionId":"root","update":{"sessionUpdate":"tool_call_update","toolCallId":"id","rawInput":{"key":"new"},"status":"` + status + `"}}`
			for _, msg := range []string{start, last, last} {
				sendNotification(t, s, "session/update", msg)
			}
			var frames, ends, args int
			for _, r := range s.records.pending {
				if f := r.GetNativeFrame(); f != nil && strings.Contains(f.RawJson, `"status":"`+status+`"`) {
					frames++
				}
				e := r.GetSemanticEvent()
				if e.GetArgumentsJson() == `{"key":"new"}` {
					args++
				}
				if e.GetKind() != pb.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_COMPLETED {
					continue
				}
				ends++
				if e.IsError != (status != "completed") || (status == "cancelled" && e.Attributes["status"] != "cancelled") {
					t.Errorf("bad terminal: %v", e)
				}
			}
			if frames != 2 || ends != 1 || args != 1 {
				t.Fatalf("terminal frames=%d completions=%d argument updates=%d", frames, ends, args)
			}
		})
	}
}

func TestToolReusePerTurnAndNativeSession(t *testing.T) {
	s := projectionSession()
	finish := func(id string) {
		msg := `{"sessionId":"` + id + `","update":{"sessionUpdate":"tool_call","toolCallId":"shared","title":"read","status":"completed"}}`
		sendNotification(t, s, "session/update", msg)
	}
	s.startLocked(promptInput{})
	finish("root")
	finish("root")
	finish("other")
	<-s.wake
	s.startLocked(promptInput{})
	finish("root")
	var completions int
	for _, r := range s.records.pending {
		if r.GetSemanticEvent().GetKind() == pb.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_COMPLETED {
			completions++
		}
	}
	if completions != 3 {
		t.Fatalf("got %d completions", completions)
	}
}
