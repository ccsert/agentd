package acp

import (
	"encoding/json"
	"strings"
)

const maxPreviewBytes = 32 << 10

// The live stream is speculative. Keep bounded text in the current process
// only. An abandoned attempt and a committed ACP message both supersede it.
type assistantPreview struct {
	attempt  string
	full     bool
	text     strings.Builder
	revision uint64
	changed  chan struct{}
}

func (p *assistantPreview) notify() {
	p.revision++
	if p.changed != nil {
		close(p.changed)
		p.changed = nil
	}
}

func (p *assistantPreview) clear() {
	p.attempt = ""
	p.full = false
	if p.text.Len() > 0 {
		p.text.Reset()
		p.notify()
	}
}

func (s *acpSession) receivePreview(raw json.RawMessage) {
	if len(raw) > maxNativeFrameBytes {
		return
	}
	var frame struct {
		SessionID string `json:"sessionId"`
		Attempt   string `json:"attempt"`
		Type      string `json:"type"`
		Text      string `json:"text"`
	}
	if json.Unmarshal(raw, &frame) != nil || frame.Attempt == "" || len(frame.Attempt) > 256 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.dshModelSwitch || s.parked || s.closing || s.active == nil || s.nativeID == "" || string(s.nativeID) != frame.SessionID {
		return
	}
	p := &s.preview
	switch frame.Type {
	case "start":
		p.clear()
		p.attempt = frame.Attempt
	case "end":
		if p.attempt == frame.Attempt {
			p.clear()
		}
	case "chunk":
		if p.full || p.attempt != frame.Attempt || frame.Text == "" {
			return
		}
		if p.text.Len()+len(frame.Text) > maxPreviewBytes {
			p.full = true
			return
		}
		p.text.WriteString(frame.Text)
		p.notify()
	}
}

func (s *acpSession) AssistantPreview() (string, uint64, <-chan struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.dshModelSwitch || s.closing || s.parked || s.active == nil {
		return "", 0, nil
	}
	p := &s.preview
	if p.changed == nil {
		p.changed = make(chan struct{})
	}
	return p.text.String(), p.revision, p.changed
}
