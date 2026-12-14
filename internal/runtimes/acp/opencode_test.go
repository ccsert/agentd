package acp

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	acpsdk "github.com/coder/acp-go-sdk"
)

func TestOpenCodeSessionOptions(t *testing.T) {
	for _, tt := range []struct {
		runtime, version string
		children, hint   bool
	}{
		{"opencode", "opencode v2.5.1", true, true},
		{"opencode", "2.3.0", true, true},
		{"opencode", "v2.2.7", false, true},
		{"opencode", "v1.19.6", false, false},
		{"opencode", "", false, true},
		{"other", "2.5.1", false, false},
	} {
		d := New(Spec{ID: tt.runtime})
		for _, host := range []bool{false, true} {
			caps := d.clientCapabilities(tt.version, host)
			if (caps != nil && string(caps.Meta[openCodeChildUpdates]) == "true") != tt.children || (caps != nil && caps.Elicitation != nil) != host {
				t.Fatalf("%+v, host=%t: %+v", tt, host, caps)
			}
			if caps != nil && tt.children {
				raw, err := json.Marshal(caps)
				if err != nil || !strings.Contains(string(raw), `"opencode/child-session-updates":true`) {
					t.Fatalf("wire capabilities %s (%v)", raw, err)
				}
			}
		}
		if d.toolInstructions(tt.version, nil) != "" {
			t.Fatal("hint without MCP")
		}
		hint := d.toolInstructions(tt.version, []acpsdk.McpServer{{}})
		if (strings.Contains(hint, "execute") && strings.Contains(hint, "search({namespace:") && strings.Contains(hint, "blindly")) != tt.hint {
			t.Fatalf("%+v: unexpected hint %q", tt, hint)
		}
	}
}

func TestOpenCodeBackgroundChild(t *testing.T) {
	s := projectionSession()
	s.openCodeChildren = true
	s.runState = pb.RunState_RUN_STATE_SUCCEEDED
	const child = `{"rootSessionId":"root","parentSessionId":"root","childSessionId":"child",`
	const status = child + `"type":"status","status":"created"}`
	sendNotification(t, s, openCodeChildMethod, status)
	sendNotification(t, s, openCodeChildMethod, status)
	sendNotification(t, s, "session/update", `{"sessionId":"root","update":{"sessionUpdate":"tool_call","toolCallId":"a","name":"subagent","title":"Delegate","status":"completed","rawOutput":{"metadata":{"sessionID":"child"}}}}`)
	sendNotification(t, s, openCodeChildMethod, child+`"type":"update","update":{"sessionUpdate":"tool_call","toolCallId":"b","name":"subagent","title":"Delegate","status":"completed","rawOutput":{"metadata":{"sessionID":"nested"}}}}`)
	const nested = `{"rootSessionId":"root","parentSessionId":"child","childSessionId":"nested",`
	const text = `"update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"deep"},"_meta":{"opencode/child-session":{"id":"nested","parentID":"child"}}}}`
	sendNotification(t, s, openCodeChildMethod, nested+`"type":"update",`+text)
	sendNotification(t, s, "session/update", `{"sessionId":"root",`+text)
	sendNotification(t, s, openCodeChildMethod, nested+`"type":"status","status":"failed"}`)
	var texts, frames int
	var statuses []string
	for _, r := range s.records.pending {
		if r.GetNativeFrame().GetFrameType() == openCodeChildMethod {
			frames++
		}
		e := r.GetSemanticEvent()
		if e.GetText() == "deep" {
			texts++
			if r.NativeSessionId != "nested" || !slices.Equal(r.AgentPath, []string{"a", "b"}) {
				t.Fatalf("wrong attribution %v", r)
			}
		}
		if e.GetKind() == pb.SemanticEventKind_SEMANTIC_EVENT_KIND_SUBAGENT_LINKED && e.Attributes["status"] != "" {
			statuses = append(statuses, e.Attributes["status"])
		}
		if r.GetControlEvent() != nil {
			t.Fatalf("unexpected root control %v", r)
		}
	}
	if frames != 5 || texts != 1 || !slices.Equal(statuses, []string{"created", "failed"}) || s.runState != pb.RunState_RUN_STATE_SUCCEEDED {
		t.Fatalf("frames=%d texts=%d statuses=%v state=%v", frames, texts, statuses, s.runState)
	}
}

func TestChildNotificationScope(t *testing.T) {
	s := projectionSession()
	const initial = `{"rootSessionId":"root","parentSessionId":"root","childSessionId":"child","type":"status","status":"running"}`
	sendNotification(t, s, openCodeChildMethod, initial)
	if len(s.records.pending) != 0 {
		t.Fatal("accepted unnegotiated child")
	}
	s.openCodeChildren = true
	sendNotification(t, s, openCodeChildMethod, initial)
	before := len(s.records.pending)
	for _, raw := range []string{
		strings.Replace(initial, `"rootSessionId":"root"`, `"rootSessionId":"foreign"`, 1),
		strings.Replace(initial, `"child"`, `"root"`, 1),
		strings.Replace(initial, `"parentSessionId":"root"`, `"parentSessionId":"child"`, 1),
		strings.Replace(initial, `"type":"status"`, `"type":"update"`, 1),
	} {
		if _, err := s.handleClientRequest(t.Context(), openCodeChildMethod, []byte(raw)); err == nil {
			t.Fatalf("accepted invalid notification %s", raw)
		}
	}
	if len(s.records.pending) != before {
		t.Fatal("invalid child mutated stream")
	}
}
