package claude

import (
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"slices"
	"testing"
)

func TestNestedAgentPaths(t *testing.T) {
	s := &session{active: &input{}, stopping: make(chan struct{}), events: make(chan *pb.RecordEnvelope, 64)}
	for _, raw := range []string{
		`{"type":"assistant","message":{"content":[{"type":"tool_use","id":"a","name":"Agent","input":{}}]}}`,
		`{"type":"assistant","parent_tool_use_id":"a","message":{"content":[{"type":"tool_use","id":"b","name":"Task","input":{}}]}}`,
		`{"type":"assistant","message":{"content":[{"type":"tool_use","id":"sibling","name":"Agent","input":{}}]}}`,
		`{"type":"assistant","parent_tool_use_id":"b","message":{"content":[{"type":"text","text":"reply"}]}}`,
	} {
		if err := s.handleFrame([]byte(raw), false); err != nil {
			t.Fatal(err)
		}
	}
	found := false
	for len(s.events) > 0 {
		r := <-s.events
		if e := r.GetSemanticEvent(); e.GetText() == "reply" {
			found = true
			if !slices.Equal(r.AgentPath, []string{"a", "b"}) {
				t.Error(r.AgentPath)
			}
		}
	}
	if !found {
		t.Fatal("missing reply")
	}
	if !slices.Equal(s.envelope("sibling").AgentPath, []string{"sibling"}) {
		t.Fatal("crossed branches")
	}
	if !slices.Equal(s.envelope("unknown").AgentPath, []string{"unknown"}) {
		t.Fatal("invented ancestor")
	}
}
