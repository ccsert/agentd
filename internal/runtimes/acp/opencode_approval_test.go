package acp

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestOpenCodeApprovalTracksEachCallAndRejectsLateAnswers(t *testing.T) {
	s, records := openFake(t, "host", false, &pb.RunSpec{ApprovalMode: "ask", Prompt: "hold"}, nil)
	records.text("prompt:hold")
	var previous string
	for _, action := range []string{"allow", "decline", "cancel", "abort"} {
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan bool, 1)
		go func() { done <- s.approveMCP(ctx, "test-parts", "read", json.RawMessage(`{"part":"example"}`)) }()
		ev := records.control(pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED)
		request := ev.GetInteraction()
		id := request.GetRequestId()
		if ev.RunState != pb.RunState_RUN_STATE_WAITING_INTERACTION || id == "" || id == previous || !strings.Contains(request.Prompt, "test-parts / read") || !strings.Contains(request.Prompt, "example") {
			cancel()
			t.Fatalf("bad approval %+v", ev)
		}
		previous = id
		answer := &pb.AnswerInteractionCommand{RequestId: id, Approved: action == "allow"}
		switch action {
		case "cancel":
			cancel()
		case "abort":
			if err := s.Abort(t.Context(), "stop"); err != nil {
				cancel()
				t.Fatal(err)
			}
		default:
			if err := s.AnswerInteraction(t.Context(), answer); err != nil {
				cancel()
				t.Fatal(err)
			}
		}
		answer.Approved = true
		if err := s.AnswerInteraction(t.Context(), answer); err == nil {
			cancel()
			t.Fatal("late approval accepted")
		}
		select {
		case ok := <-done:
			cancel()
			if ok != (action == "allow") {
				t.Fatalf("%s: allowed=%t", action, ok)
			}
		case <-time.After(2 * time.Second):
			cancel()
			t.Fatal("blocked approval")
		}
		if e := records.control(pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_RESOLVED); e.GetInteraction().GetRequestId() != id {
			t.Fatal("wrong resolution")
		}
	}
}

func TestOpenCodeGuardDoesNotFallBackToDirectEndpoint(t *testing.T) {
	req := spi.OpenRequest{Spec: &pb.RunSpec{McpServers: []*pb.McpServerSpec{
		{Name: "local", Transport: "stdio", Command: "test"},
		{Name: "remote", Transport: "http", Endpoint: "invalid://example.invalid"},
	}}}
	servers, err := mcpServers(req)
	if err != nil {
		t.Fatal(err)
	}
	s := new(acpSession)
	if got, err := s.guardOpenCodeTools(t.Context(), req, servers); err == nil || got != nil {
		t.Fatal("required endpoint should be refused")
	}
	req.Spec.McpServers[1].Optional = true
	got, err := s.guardOpenCodeTools(t.Context(), req, servers)
	if err != nil || len(got) != 1 || got[0].Stdio.Name != "local" {
		t.Fatalf("optional endpoint not skipped: %v %v", got, err)
	}
}
