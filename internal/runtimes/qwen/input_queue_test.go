package qwen

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func startTestQwenSession(t *testing.T) (*session, chan string, chan string) {
	t.Helper()
	s := newSession(spi.OpenRequest{Spec: &pb.RunSpec{RunId: "run-q", SessionId: "sess-q", ApprovalMode: "ask"}}, "qwen-handle")
	lines := make(chan string, 64)
	sentTexts := make(chan string, 64)
	s.lifecycle.Go(func() {
		defer close(s.done)
		defer close(s.events)
		force, err := s.loop(lines, nil, nil)
		s.finish(force, err)
	})
	go func() {
		for raw := range s.writes {
			var msg struct {
				Type    string `json:"type"`
				Message struct {
					Content []struct {
						Type string `json:"type"`
						Text string `json:"text"`
					} `json:"content"`
				} `json:"message"`
			}
			if json.Unmarshal(raw, &msg) == nil && msg.Type == "user" && len(msg.Message.Content) == 1 {
				sentTexts <- msg.Message.Content[0].Text
			}
		}
	}()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	t.Cleanup(cancel)
	t.Cleanup(func() { s.Close(context.Background(), true) })
	lines <- fmt.Sprintf(`{"type":"control_response","response":{"subtype":"success","request_id":%q}}`, s.initID)
	select {
	case <-s.ready:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	return s, lines, sentTexts
}

func TestQwenInputQueueEditMoveWithdrawAndBounds(t *testing.T) {
	s, lines, sentTexts := startTestQwenSession(t)
	ctx := t.Context()

	var records []*pb.RecordEnvelope
	var recMu sync.Mutex
	drained := make(chan struct{})
	go func() {
		defer close(drained)
		for ev := range s.Events() {
			recMu.Lock()
			records = append(records, ev)
			recMu.Unlock()
		}
	}()
	seq := func() uint64 {
		t.Helper()
		var v uint64
		if err := s.call(ctx, func() error { v = s.seq; return nil }); err != nil {
			t.Fatal(err)
		}
		return v
	}

	// Empty queue read is side-effect-free.
	before := seq()
	if err := s.WithInputQueue(ctx, func(snap []spi.QueuedInput) (spi.QueueChange, error) {
		if len(snap) != 0 {
			t.Fatalf("expected empty queue, got %+v", snap)
		}
		return spi.QueueChange{}, nil
	}); err != nil {
		t.Fatalf("empty queue read failed: %v", err)
	}
	if seq() != before {
		t.Fatal("WithInputQueue emitted unexpected events")
	}

	// Start active turn.
	if r, err := s.Deliver(ctx, "cmd-0", &pb.ActorRef{ActorId: "u0"}, &pb.DeliverInputCommand{
		InputId: "in-0", Content: "active", Mode: pb.DeliveryMode_DELIVERY_MODE_AFTER_TURN,
	}); err != nil || r.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_STARTED {
		t.Fatalf("start active turn: %v %v", r, err)
	}
	if got := <-sentTexts; got != "active" {
		t.Fatalf("active wire text = %q", got)
	}

	alice := &pb.ActorRef{ActorId: "alice"}
	bob := &pb.ActorRef{ActorId: "bob"}
	for _, item := range []struct {
		cmd, id, text string
		sender        *pb.ActorRef
	}{
		{"cmd-1", "in-1", "first", alice},
		{"cmd-2", "in-2", "second", bob},
		{"cmd-3", "in-3", "third", alice},
		{"cmd-4", "in-4", "drop-legacy", bob},
	} {
		r, err := s.Deliver(ctx, item.cmd, item.sender, &pb.DeliverInputCommand{
			InputId: item.id, Content: item.text, Mode: pb.DeliveryMode_DELIVERY_MODE_AFTER_TURN,
		})
		if err != nil || r.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_QUEUED_LOCAL_WAL {
			t.Fatalf("queue %s: %v %v", item.id, r, err)
		}
	}

	// Non-text attachments are rejected at delivery time; queue contains plain-text editable entries.
	if r, err := s.Deliver(ctx, "cmd-img", alice, &pb.DeliverInputCommand{
		InputId: "in-img", Parts: []*pb.InputPart{{Kind: "image", DataBase64: "RAW"}}, Mode: pb.DeliveryMode_DELIVERY_MODE_AFTER_TURN,
	}); err != nil || r.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED {
		t.Fatalf("expected qwen to reject image attachment: %v %v", r, err)
	}

	eventsBeforeOps := seq()

	// Verify snapshot isolation and edit validation (blank & >1 MiB rejected).
	if err := s.WithInputQueue(ctx, func(snap []spi.QueuedInput) (spi.QueueChange, error) {
		if len(snap) != 4 || snap[0].InputID != "in-1" || snap[1].Sender.GetActorId() != "bob" || !snap[0].Editable {
			t.Fatalf("unexpected snapshot: %+v", snap)
		}
		snap[1].Sender.ActorId = "tampered"
		return spi.QueueChange{}, nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.WithInputQueue(ctx, func([]spi.QueuedInput) (spi.QueueChange, error) {
		return spi.QueueChange{Kind: "edit", Index: 0, Text: "   "}, nil
	}); err == nil {
		t.Fatal("expected blank edit error")
	}
	if err := s.WithInputQueue(ctx, func([]spi.QueuedInput) (spi.QueueChange, error) {
		return spi.QueueChange{Kind: "edit", Index: 0, Text: strings.Repeat("a", maxFrame/8+1)}, nil
	}); err == nil {
		t.Fatal("expected oversized edit error")
	}

	// Edit in-1, withdraw in-3, move in-2 up before in-1, move in-2 back down, then move in-2 up again.
	if err := s.WithInputQueue(ctx, func([]spi.QueuedInput) (spi.QueueChange, error) {
		return spi.QueueChange{Kind: "edit", Index: 0, Text: "edited-first"}, nil
	}); err != nil {
		t.Fatalf("edit failed: %v", err)
	}
	if err := s.WithInputQueue(ctx, func([]spi.QueuedInput) (spi.QueueChange, error) {
		return spi.QueueChange{Kind: "withdraw", Index: 2}, nil
	}); err != nil {
		t.Fatalf("withdraw failed: %v", err)
	}
	if err := s.WithInputQueue(ctx, func([]spi.QueuedInput) (spi.QueueChange, error) {
		return spi.QueueChange{Kind: "up", Index: 1}, nil
	}); err != nil {
		t.Fatalf("up failed: %v", err)
	}
	if err := s.WithInputQueue(ctx, func([]spi.QueuedInput) (spi.QueueChange, error) {
		return spi.QueueChange{Kind: "down", Index: 0}, nil
	}); err != nil {
		t.Fatalf("down failed: %v", err)
	}
	if err := s.WithInputQueue(ctx, func([]spi.QueuedInput) (spi.QueueChange, error) {
		return spi.QueueChange{Kind: "up", Index: 1}, nil
	}); err != nil {
		t.Fatalf("second up failed: %v", err)
	}

	// Legacy Withdraw still works.
	if err := s.Withdraw(ctx, "in-4"); err != nil {
		t.Fatalf("legacy withdraw failed: %v", err)
	}

	// Bounds checks.
	if err := s.WithInputQueue(ctx, func([]spi.QueuedInput) (spi.QueueChange, error) {
		return spi.QueueChange{Kind: "up", Index: 0}, nil
	}); err == nil {
		t.Fatal("expected up at index 0 to fail")
	}
	if err := s.WithInputQueue(ctx, func([]spi.QueuedInput) (spi.QueueChange, error) {
		return spi.QueueChange{Kind: "down", Index: 1}, nil
	}); err == nil {
		t.Fatal("expected down at last index to fail")
	}
	if seq() != eventsBeforeOps {
		t.Fatalf("queue mutations emitted extra events: before=%d after=%d", eventsBeforeOps, seq())
	}

	// Finish active turn -> in-2 ("second"), then in-1 ("edited-first").
	lines <- `{"type":"result","subtype":"success","is_error":false,"session_id":"qwen-handle"}`
	if got := <-sentTexts; got != "second" {
		t.Fatalf("first dequeued wire text = %q, want %q", got, "second")
	}
	lines <- `{"type":"result","subtype":"success","is_error":false,"session_id":"qwen-handle"}`
	if got := <-sentTexts; got != "edited-first" {
		t.Fatalf("second dequeued wire text = %q, want %q", got, "edited-first")
	}
	lines <- `{"type":"result","subtype":"success","is_error":false,"session_id":"qwen-handle"}`

	// Ensure serial loop processed final result, then inspect emitted records.
	if err := s.WithInputQueue(ctx, func(snap []spi.QueuedInput) (spi.QueueChange, error) {
		if len(snap) != 0 {
			t.Fatalf("expected drained queue, got %+v", snap)
		}
		return spi.QueueChange{}, nil
	}); err != nil {
		t.Fatal(err)
	}

	s.Close(ctx, false)
	<-drained

	var started []*pb.ControlEvent
	var userInputs []*pb.SemanticEvent
	recMu.Lock()
	for _, rec := range records {
		if ce := rec.GetControlEvent(); ce.GetKind() == pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED {
			started = append(started, ce)
		}
		if se := rec.GetSemanticEvent(); se.GetKind() == pb.SemanticEventKind_SEMANTIC_EVENT_KIND_USER_INPUT {
			userInputs = append(userInputs, se)
		}
	}
	recMu.Unlock()

	if len(started) != 3 || started[1].GetInputId() != "in-2" || started[1].GetCommandId() != "cmd-2" || started[1].GetSender().GetActorId() != "bob" ||
		started[2].GetInputId() != "in-1" || started[2].GetCommandId() != "cmd-1" || started[2].GetSender().GetActorId() != "alice" {
		t.Fatalf("unexpected TURN_STARTED sequence: %v", started)
	}
	if len(userInputs) != 3 || userInputs[1].GetText() != "second" || userInputs[2].GetText() != "edited-first" {
		t.Fatalf("unexpected USER_INPUT sequence: %v", userInputs)
	}

	// Closed session returns io.ErrClosedPipe cleanly.
	if err := s.WithInputQueue(ctx, func([]spi.QueuedInput) (spi.QueueChange, error) {
		return spi.QueueChange{}, nil
	}); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("expected io.ErrClosedPipe after close, got %v", err)
	}
}

func TestQwenInputQueueConcurrentDequeueRace(t *testing.T) {
	s, lines, sentTexts := startTestQwenSession(t)
	ctx := t.Context()

	go func() {
		for range s.Events() {
		}
	}()

	if _, err := s.Deliver(ctx, "c0", nil, &pb.DeliverInputCommand{
		InputId: "t0", Content: "seed", Mode: pb.DeliveryMode_DELIVERY_MODE_AFTER_TURN,
	}); err != nil {
		t.Fatal(err)
	}
	<-sentTexts

	const total = 20
	for i := range total {
		id := fmt.Sprintf("q-%d", i)
		r, err := s.Deliver(ctx, "cmd-"+id, &pb.ActorRef{ActorId: "u"}, &pb.DeliverInputCommand{
			InputId: id, Content: "orig-" + id, Mode: pb.DeliveryMode_DELIVERY_MODE_AFTER_TURN,
		})
		if err != nil || r.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_QUEUED_LOCAL_WAL {
			t.Fatalf("queue %s: %v %v", id, r, err)
		}
	}

	var mu sync.Mutex
	withdrawn := map[string]bool{}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for g := range 4 {
		wg.Go(func() {
			step := 0
			for {
				select {
				case <-stop:
					return
				default:
				}
				step++
				_ = s.WithInputQueue(ctx, func(snap []spi.QueuedInput) (spi.QueueChange, error) {
					if len(snap) == 0 {
						return spi.QueueChange{}, nil
					}
					switch (step + g) % 4 {
					case 0:
						return spi.QueueChange{}, nil
					case 1:
						idx := len(snap) - 1
						return spi.QueueChange{Kind: "edit", Index: idx, Text: fmt.Sprintf("ed-%s-%d-%d", snap[idx].InputID, g, step)}, nil
					case 2:
						if len(snap) >= 2 {
							return spi.QueueChange{Kind: "up", Index: len(snap) - 1}, nil
						}
						return spi.QueueChange{}, nil
					default:
						if len(snap) > 4 {
							idx := len(snap) - 1
							mu.Lock()
							withdrawn[snap[idx].InputID] = true
							mu.Unlock()
							return spi.QueueChange{Kind: "withdraw", Index: idx}, nil
						}
						return spi.QueueChange{}, nil
					}
				})
			}
		})
	}

	lines <- `{"type":"result","subtype":"success","is_error":false,"session_id":"qwen-handle"}`
	ran := []string{}
	for {
		select {
		case text := <-sentTexts:
			ran = append(ran, text)
			lines <- `{"type":"result","subtype":"success","is_error":false,"session_id":"qwen-handle"}`
		case <-time.After(150 * time.Millisecond):
			var empty bool
			_ = s.WithInputQueue(ctx, func(snap []spi.QueuedInput) (spi.QueueChange, error) {
				empty = len(snap) == 0
				return spi.QueueChange{}, nil
			})
			if empty {
				goto done
			}
		}
	}
done:
	close(stop)
	wg.Wait()

	mu.Lock()
	want := total - len(withdrawn)
	mu.Unlock()
	if len(ran) != want {
		t.Fatalf("ran %d turns, want %d (withdrawn=%d)", len(ran), want, len(withdrawn))
	}
	for _, text := range ran {
		for id := range withdrawn {
			if strings.Contains(text, "-"+id+"-") || text == "orig-"+id {
				t.Fatalf("withdrawn input %s was executed: %q", id, text)
			}
		}
	}
}
