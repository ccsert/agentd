package acp

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestDSHPreviewIsProvisionalAndScoped(t *testing.T) {
	s := &acpSession{nativeID: "root", active: &promptTurn{}, dshModelSwitch: true}
	send := func(session, attempt, kind, text string) {
		frame, err := json.Marshal(map[string]string{"sessionId": session, "attempt": attempt, "type": kind, "text": text})
		if err != nil {
			t.Fatal(err)
		}
		if _, e := s.handleClientRequest(t.Context(), "_agentd/assistant_preview", frame); e != nil {
			t.Fatal(e)
		}
	}
	_, _, ready := s.AssistantPreview()
	send("root", "a", "start", "")
	send("child", "a", "chunk", "private")
	send("root", "b", "chunk", "stale")
	send("root", "a", "reasoning", "hidden")
	if text, rev, _ := s.AssistantPreview(); text != "" || rev != 0 || disconnected(ready) {
		t.Fatal("foreign or non-text update accepted")
	}
	send("root", "a", "chunk", "青")
	if !disconnected(ready) {
		t.Fatal("waiter not woken")
	}
	send("root", "a", "chunk", "竹")
	if text, rev, _ := s.AssistantPreview(); text != "青竹" || rev != 2 {
		t.Fatal("delta not projected")
	}
	send("root", "a", "end", "")
	if text, rev, _ := s.AssistantPreview(); text != "" || rev != 3 {
		t.Fatal("abandoned answer retained")
	}
	send("root", "b", "start", "")
	send("root", "b", "chunk", "正文")
	send("root", "a", "end", "")
	send("root", "b", "chunk", strings.Repeat("x", maxPreviewBytes))
	if text, _, _ := s.AssistantPreview(); text != "正文" {
		t.Fatal("oversize or late update changed preview")
	}
	s.preview.clear()
	send("root", "b", "chunk", "late")
	if text, _, _ := s.AssistantPreview(); text != "" {
		t.Fatal("committed answer duplicated")
	}
	s.active = nil
	if _, _, next := s.AssistantPreview(); next != nil {
		t.Fatal("idle turn still live")
	}
}
