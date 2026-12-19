package qwen

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestQueueAndAbort(t *testing.T) {
	s := newSession(spi.OpenRequest{Spec: &pb.RunSpec{ApprovalMode: "ask"}}, "session")
	lines := make(chan string, 4)
	s.lifecycle.Go(func() {
		defer close(s.done)
		defer close(s.events)
		force, err := s.loop(lines, nil, nil)
		s.finish(force, err)
	})
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	defer s.Close(ctx, true)
	lines <- fmt.Sprintf(`{"type":"control_response","response":{"subtype":"success","request_id":%q}}`, s.initID)
	select {
	case <-s.ready:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	deliver := func(id string, mode pb.DeliveryMode, status pb.DeliveryStatus) {
		t.Helper()
		r, err := s.Deliver(ctx, id, nil, &pb.DeliverInputCommand{Content: id, InputId: id, Mode: mode})
		if err != nil || r.DeliveryStatus != status {
			t.Fatalf("delivery: %v %v", r, err)
		}
	}
	after := pb.DeliveryMode_DELIVERY_MODE_AFTER_TURN
	deliver("a", after, pb.DeliveryStatus_DELIVERY_STATUS_STARTED)
	deliver("b", pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE, pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_BUSY)
	deliver("c", pb.DeliveryMode_DELIVERY_MODE_NOW, pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED)
	for i := range maxQueue {
		deliver(fmt.Sprint(i), after, pb.DeliveryStatus_DELIVERY_STATUS_QUEUED_LOCAL_WAL)
	}
	deliver("overflow", after, pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_BUSY)
	if err := s.Withdraw(ctx, "2"); err != nil {
		t.Fatal(err)
	}
	lines <- `{"type":"control_request","request_id":"wire-id","request":{"subtype":"can_use_tool","tool_name":"edit","input":{"path":"sample"}}}`
	var id string
	for id == "" {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case ev := <-s.Events():
			id = ev.GetControlEvent().GetInteraction().GetRequestId()
		}
	}
	answer := &pb.AnswerInteractionCommand{RequestId: id}
	if err := s.AnswerInteraction(ctx, answer); err != nil {
		t.Fatal(err)
	}
	if err := s.AnswerInteraction(ctx, answer); err == nil {
		t.Fatal("stale answer accepted")
	}
	var turn string
	if err := s.call(ctx, func() error { turn = s.turn; return nil }); err != nil || turn == "" {
		t.Fatalf("missing active turn: %v", err)
	}
	if err := s.InterruptTurn(ctx, "stale"); err != nil {
		t.Fatal(err)
	}
	if err := s.call(ctx, func() error {
		if s.interruptID != "" {
			return errors.New("stale request interrupted a later turn")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.InterruptTurn(ctx, turn); err != nil {
		t.Fatal(err)
	}
	if err := s.call(ctx, func() error {
		if s.interruptID == "" || len(s.queue) != maxQueue-1 {
			return errors.New("targeted interrupt lost queued input")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	n, err := s.AbortWithQueueReport(ctx, "test")
	if err != nil || n != maxQueue-1 {
		t.Fatalf("abort: %d %v", n, err)
	}
	lines <- `{"type":"result","is_error":true,"subtype":"error"}`
	for {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case ev := <-s.Events():
			if c := ev.GetControlEvent(); c.GetKind() == pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED {
				if c.RunState != pb.RunState_RUN_STATE_CANCELLED {
					t.Fatal(c)
				}
				return
			}
		}
	}
}
func TestRejectUnsupported(t *testing.T) {
	for _, spec := range []*pb.RunSpec{
		{UserConfigurationMode: "exclude"}, {ApprovalMode: "auto_safe"}, {ForkSession: true}, {ModelProvider: &pb.ModelProviderConfig{}},
		{McpServers: []*pb.McpServerSpec{{Name: "m", Locked: true}}}, {McpServers: []*pb.McpServerSpec{{Name: "m", AllowedTools: []string{"echo"}}}},
		{InputParts: []*pb.InputPart{{Kind: "image"}}}, {NativeSessionHandle: "latest"}, {OutputSchemaJson: "{}"},
	} {
		_, err := New("missing").OpenSession(t.Context(), spi.OpenRequest{Spec: spec})
		var unsupported *spi.StartupError
		if !errors.As(err, &unsupported) || unsupported.Code != pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION {
			t.Fatalf("unexpected rejection: %v", err)
		}
	}
}
func TestProjectionAndBoundedFailure(t *testing.T) {
	s := newSession(spi.OpenRequest{Spec: &pb.RunSpec{ApprovalMode: "unattended"}}, "h")
	if err := s.start(input{text: "hello"}); err != nil {
		t.Fatal(err)
	}
	<-s.writes
	if err := s.receive(`{"type":"control_request","request_id":"r","request":{"subtype":"can_use_tool","tool_name":"read","input":{}}}`); err != nil {
		t.Fatal(err)
	}
	var msg struct {
		Response struct{ Response struct{ Behavior string } }
	}
	if err := json.Unmarshal(<-s.writes, &msg); err != nil || msg.Response.Response.Behavior != "deny" {
		t.Fatal("missing denial")
	}
	if err := s.receive("invalid"); err == nil {
		t.Fatal("accepted malformed frame")
	}
	for range cap(s.events) {
		s.control(&pb.ControlEvent{})
	}
	if s.fatal == nil {
		t.Fatal("missing overflow failure")
	}
	s.finish(false, s.fatal)
	if s.outcome != pb.RunState_RUN_STATE_FAILED {
		t.Fatal(s.outcome)
	}
}

func TestQwenFixture(t *testing.T) {
	mode := os.Getenv("AGENTD_TEST_QWEN_FIXTURE")
	if mode == "" {
		return
	}
	var init frame
	decoder := json.NewDecoder(os.Stdin)
	if decoder.Decode(&init) != nil || init.Request.Subtype != "initialize" {
		os.Exit(3)
	}
	switch mode {
	case "hang":
		time.Sleep(10 * time.Second)
	case "reject":
		fmt.Printf(`{"type":"control_response","response":{"subtype":"error","request_id":%q}}`+"\n", init.RequestID)
	case "crash":
		fmt.Printf(`{"type":"control_response","response":{"subtype":"success","request_id":%q}}`+"\n", init.RequestID)
		var prompt frame
		if decoder.Decode(&prompt) != nil || prompt.Type != "user" {
			os.Exit(2)
		}
		fmt.Println("not-json")
	}
	os.Exit(1)
}

func TestQwenLifecycle(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"hang", "reject", "crash"} {
		t.Run(mode, func(t *testing.T) {
			d := New(exe)
			d.prefix = []string{"-test.run=^TestQwenFixture$", "--"}
			d.environment = []string{"AGENTD_TEST_QWEN_FIXTURE=" + mode}
			timeout := 3 * time.Second
			if mode == "hang" {
				timeout = 150 * time.Millisecond
			}
			ctx, cancel := context.WithTimeout(t.Context(), timeout)
			defer cancel()
			s, err := d.OpenSession(ctx, spi.OpenRequest{ResolvedWorkdir: t.TempDir(), Spec: &pb.RunSpec{Prompt: "hi"}})
			if mode != "crash" {
				if err == nil {
					s.Close(context.Background(), true)
					t.Fatal("expected startup failure")
				}
				if mode == "hang" && !errors.Is(err, context.DeadlineExceeded) {
					t.Fatal(err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close(context.Background(), true)
			terminal := false
			for {
				select {
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				case e, ok := <-s.Events():
					if !ok {
						if !terminal {
							t.Fatal("no terminal record")
						}
						return
					}
					if c := e.GetControlEvent(); c.GetKind() == pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL {
						if c.GetFailure().GetCode() != pb.FailureCode_FAILURE_CODE_PROCESS_CRASHED || c.CleanupState != pb.CleanupState_CLEANUP_STATE_CONFIRMED {
							t.Fatal(c)
						}
						terminal = true
					}
				}
			}
		})
	}
}
