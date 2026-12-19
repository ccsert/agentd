package claude

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"agentd.dev/agentd/internal/runtimes"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

type claudeQueueHarness struct {
	s         *session
	wireCh    chan string
	outWriter *os.File
	records   []*pb.RecordEnvelope
	recordMu  sync.Mutex
	closeFn   func()
}

func newClaudeQueueHarness(t *testing.T) *claudeQueueHarness {
	t.Helper()
	stdinR, stdinW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	stdoutR, stdoutW, err := os.Pipe()
	if err != nil {
		_ = stdinR.Close()
		_ = stdinW.Close()
		t.Fatal(err)
	}

	s := &session{
		stdin:        stdinW,
		events:       make(chan *pb.RecordEnvelope, 256),
		stopping:     make(chan struct{}),
		done:         make(chan struct{}),
		streamID:     "stream-claude",
		sessionID:    "sess-claude",
		runID:        "run-claude",
		nativeID:     fakeSession,
		interactions: make(map[string]pendingInteraction),
		diagnostics:  runtimes.NewDiagnosticScrubber(&pb.RunSpec{}),
	}
	h := &claudeQueueHarness{
		s:         s,
		wireCh:    make(chan string, 64),
		outWriter: stdoutW,
	}

	var ioWG sync.WaitGroup
	ioWG.Go(func() {
		dec := json.NewDecoder(stdinR)
		for {
			var frame struct {
				Type    string `json:"type"`
				Message struct {
					Role    string          `json:"role"`
					Content json.RawMessage `json:"content"`
				} `json:"message"`
			}
			if err := dec.Decode(&frame); err != nil {
				return
			}
			if frame.Type == "user" {
				h.wireCh <- string(frame.Message.Content)
			}
		}
	})
	ioWG.Go(func() {
		_ = s.readFrames(stdoutR)
	})
	drained := make(chan struct{})
	go func() {
		defer close(drained)
		for rec := range s.Events() {
			h.recordMu.Lock()
			h.records = append(h.records, rec)
			h.recordMu.Unlock()
		}
	}()

	var once sync.Once
	h.closeFn = func() {
		once.Do(func() {
			s.requestClose(true)
			_ = stdoutW.Close()
			_ = stdinW.Close()
			ioWG.Wait()
			_ = stdinR.Close()
			_ = stdoutR.Close()
			s.mu.Lock()
			s.finished = true
			close(s.events)
			s.mu.Unlock()
			close(s.done)
			<-drained
		})
	}
	t.Cleanup(h.closeFn)
	return h
}

func (h *claudeQueueHarness) waitWire(t *testing.T) string {
	t.Helper()
	select {
	case content := <-h.wireCh:
		return content
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for Claude user message")
		return ""
	}
}

func (h *claudeQueueHarness) finishTurn(t *testing.T) {
	t.Helper()
	if _, err := fmt.Fprintln(h.outWriter, resultFrame); err != nil {
		t.Fatalf("write result frame: %v", err)
	}
}

func (h *claudeQueueHarness) seq() uint64 {
	h.s.mu.Lock()
	defer h.s.mu.Unlock()
	return h.s.seq
}

func TestClaudeInputQueueEditMoveWithdrawAndAttachments(t *testing.T) {
	h := newClaudeQueueHarness(t)
	ctx := t.Context()

	// Empty queue read is side-effect-free.
	before := h.seq()
	if err := h.s.WithInputQueue(ctx, func(snap []spi.QueuedInput) (spi.QueueChange, error) {
		if len(snap) != 0 {
			t.Fatalf("expected empty queue, got %+v", snap)
		}
		return spi.QueueChange{}, nil
	}); err != nil {
		t.Fatalf("empty read failed: %v", err)
	}
	if h.seq() != before {
		t.Fatal("WithInputQueue emitted unexpected events")
	}

	// Start active turn so subsequent deliveries queue locally.
	res, err := h.s.Deliver(ctx, "cmd-0", &pb.ActorRef{ActorId: "u0"}, &pb.DeliverInputCommand{
		InputId: "in-0", Content: "active", Mode: pb.DeliveryMode_DELIVERY_MODE_AFTER_TURN,
	})
	if err != nil || res.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_STARTED {
		t.Fatalf("start active turn: %v %v", res, err)
	}
	if got := h.waitWire(t); got != `"active"` {
		t.Fatalf("active wire = %s", got)
	}

	alice := &pb.ActorRef{ActorId: "alice", DisplayName: "Alice"}
	bob := &pb.ActorRef{ActorId: "bob", DisplayName: "Bob"}
	imgParts := []*pb.InputPart{
		{Kind: "text", Text: "Inspect"},
		{Kind: "image", DataBase64: "RAW_CLAUDE_BASE64_SECRET", MimeType: "image/png", Label: "Shot"},
		{Kind: "file_ref", Path: "src/app.go", StartLine: 2, EndLine: 5, Label: "App"},
	}

	deliverQueued := func(cmdID, inID string, sender *pb.ActorRef, content string, parts []*pb.InputPart) {
		t.Helper()
		r, err := h.s.Deliver(ctx, cmdID, sender, &pb.DeliverInputCommand{
			InputId: inID, Content: content, Parts: parts, Mode: pb.DeliveryMode_DELIVERY_MODE_AFTER_TURN,
		})
		if err != nil || r.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_QUEUED_LOCAL_WAL {
			t.Fatalf("queue %s: %v %v", inID, r, err)
		}
	}
	deliverQueued("cmd-1", "in-1", alice, "orig-1", nil)
	deliverQueued("cmd-2", "in-2", bob, "with-img", imgParts)
	// Multi-part plain text starts with non-nil blocks; edit must replace wireContent too.
	deliverQueued("cmd-3", "in-3", alice, "head", []*pb.InputPart{{Kind: "text", Text: "tail"}})
	deliverQueued("cmd-4", "in-4", bob, "drop-via-queue", nil)
	deliverQueued("cmd-5", "in-5", alice, "drop-via-legacy", nil)

	eventsBeforeOps := h.seq()

	// Snapshot hides raw base64/attachment payloads and marks only plain text editable.
	if err := h.s.WithInputQueue(ctx, func(snap []spi.QueuedInput) (spi.QueueChange, error) {
		if len(snap) != 5 {
			t.Fatalf("expected 5 queued items, got %d", len(snap))
		}
		if snap[0].InputID != "in-1" || snap[0].Text != "orig-1" || !snap[0].Editable || snap[0].Sender.GetActorId() != "alice" {
			t.Fatalf("bad snap[0]: %+v", snap[0])
		}
		if snap[1].InputID != "in-2" || snap[1].Editable || snap[1].Sender.GetActorId() != "bob" {
			t.Fatalf("bad snap[1]: %+v", snap[1])
		}
		if strings.Contains(snap[1].Text, "RAW_CLAUDE_BASE64_SECRET") || !strings.Contains(snap[1].Text, "[image] Shot") {
			t.Fatalf("bad attachment snapshot text: %q", snap[1].Text)
		}
		if snap[2].InputID != "in-3" || snap[2].Text != "head\ntail" || !snap[2].Editable {
			t.Fatalf("bad snap[2]: %+v", snap[2])
		}
		return spi.QueueChange{}, nil
	}); err != nil {
		t.Fatal(err)
	}

	// Reject editing attachment item even if callback tampers with snapshot.Editable.
	if err := h.s.WithInputQueue(ctx, func(snap []spi.QueuedInput) (spi.QueueChange, error) {
		snap[1].Editable = true
		return spi.QueueChange{Kind: "edit", Index: 1, Text: "tampered"}, nil
	}); err == nil {
		t.Fatal("expected attachment edit error")
	}

	// Edit plain text and multi-part text entries.
	if err := h.s.WithInputQueue(ctx, func([]spi.QueuedInput) (spi.QueueChange, error) {
		return spi.QueueChange{Kind: "edit", Index: 0, Text: "edited-1"}, nil
	}); err != nil {
		t.Fatalf("edit in-1 failed: %v", err)
	}
	if err := h.s.WithInputQueue(ctx, func([]spi.QueuedInput) (spi.QueueChange, error) {
		return spi.QueueChange{Kind: "edit", Index: 2, Text: "edited-3"}, nil
	}); err != nil {
		t.Fatalf("edit in-3 failed: %v", err)
	}

	// Withdraw in-4 via WithInputQueue, move attachment in-2 up, move in-1 down after in-3.
	if err := h.s.WithInputQueue(ctx, func([]spi.QueuedInput) (spi.QueueChange, error) {
		return spi.QueueChange{Kind: "withdraw", Index: 3}, nil
	}); err != nil {
		t.Fatalf("withdraw failed: %v", err)
	}
	if err := h.s.WithInputQueue(ctx, func([]spi.QueuedInput) (spi.QueueChange, error) {
		return spi.QueueChange{Kind: "up", Index: 1}, nil
	}); err != nil {
		t.Fatalf("up failed: %v", err)
	}
	if err := h.s.WithInputQueue(ctx, func([]spi.QueuedInput) (spi.QueueChange, error) {
		return spi.QueueChange{Kind: "down", Index: 1}, nil
	}); err != nil {
		t.Fatalf("down failed: %v", err)
	}

	// Legacy Withdraw still works.
	if err := h.s.Withdraw(ctx, "in-5"); err != nil {
		t.Fatalf("legacy withdraw failed: %v", err)
	}

	// Bounds checks.
	if err := h.s.WithInputQueue(ctx, func([]spi.QueuedInput) (spi.QueueChange, error) {
		return spi.QueueChange{Kind: "up", Index: 0}, nil
	}); err == nil {
		t.Fatal("expected up at index 0 to fail")
	}
	if err := h.s.WithInputQueue(ctx, func([]spi.QueuedInput) (spi.QueueChange, error) {
		return spi.QueueChange{Kind: "down", Index: 2}, nil
	}); err == nil {
		t.Fatal("expected down at last index to fail")
	}
	if h.seq() != eventsBeforeOps {
		t.Fatalf("queue operations emitted extra events: before=%d after=%d", eventsBeforeOps, h.seq())
	}

	// Finish active turn -> in-2 (with full attachment blocks), in-3 ("edited-3"), in-1 ("edited-1").
	h.finishTurn(t)
	w1 := h.waitWire(t)
	wantImgWire := `[{"type":"text","text":"with-img"},{"type":"text","text":"Inspect"},{"type":"image","source":{"type":"base64","media_type":"image/png","data":"RAW_CLAUDE_BASE64_SECRET"}},{"type":"text","text":"[file_ref] src/app.go (lines 2-5) App"}]`
	if w1 != wantImgWire {
		t.Fatalf("moved attachment wire = %s, want %s", w1, wantImgWire)
	}
	h.finishTurn(t)
	if w2 := h.waitWire(t); w2 != `"edited-3"` {
		t.Fatalf("edited multi-part text wire = %s, want %q", w2, `"edited-3"`)
	}
	h.finishTurn(t)
	if w3 := h.waitWire(t); w3 != `"edited-1"` {
		t.Fatalf("edited plain wire = %s, want %q", w3, `"edited-1"`)
	}
	h.finishTurn(t)

	deadline := time.Now().Add(3 * time.Second)
	for {
		h.s.mu.Lock()
		idle := h.s.active == nil && len(h.s.queue) == 0
		h.s.mu.Unlock()
		if idle {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for Claude turns to settle")
		}
		time.Sleep(5 * time.Millisecond)
	}

	h.recordMu.Lock()
	var started []*pb.ControlEvent
	var userInputs []*pb.SemanticEvent
	for _, rec := range h.records {
		if ce := rec.GetControlEvent(); ce.GetKind() == pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED {
			started = append(started, ce)
		}
		if se := rec.GetSemanticEvent(); se.GetKind() == pb.SemanticEventKind_SEMANTIC_EVENT_KIND_USER_INPUT {
			userInputs = append(userInputs, se)
		}
	}
	h.recordMu.Unlock()

	if len(started) != 4 ||
		started[1].GetInputId() != "in-2" || started[1].GetCommandId() != "cmd-2" || started[1].GetSender().GetActorId() != "bob" ||
		started[2].GetInputId() != "in-3" || started[2].GetCommandId() != "cmd-3" || started[2].GetSender().GetActorId() != "alice" ||
		started[3].GetInputId() != "in-1" || started[3].GetCommandId() != "cmd-1" || started[3].GetSender().GetActorId() != "alice" {
		t.Fatalf("TURN_STARTED identity mismatch: %v", started)
	}
	if len(userInputs) != 4 || userInputs[2].GetText() != "edited-3" || userInputs[3].GetText() != "edited-1" {
		t.Fatalf("USER_INPUT mismatch: %v", userInputs)
	}

	// Cancelled ctx, parked, and closed states are rejected.
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if err := h.s.WithInputQueue(canceled, func([]spi.QueuedInput) (spi.QueueChange, error) {
		return spi.QueueChange{}, nil
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	h.s.mu.Lock()
	h.s.parked = true
	h.s.mu.Unlock()
	if err := h.s.WithInputQueue(ctx, func([]spi.QueuedInput) (spi.QueueChange, error) {
		return spi.QueueChange{}, nil
	}); !errors.Is(err, errClosed) {
		t.Fatalf("expected errClosed when parked, got %v", err)
	}
	h.s.mu.Lock()
	h.s.parked = false
	h.s.mu.Unlock()

	h.closeFn()
	if err := h.s.WithInputQueue(ctx, func([]spi.QueuedInput) (spi.QueueChange, error) {
		return spi.QueueChange{}, nil
	}); !errors.Is(err, errClosed) {
		t.Fatalf("expected errClosed after close, got %v", err)
	}
}

func TestClaudeInputQueueConcurrentDequeueRace(t *testing.T) {
	h := newClaudeQueueHarness(t)
	ctx := t.Context()

	if _, err := h.s.Deliver(ctx, "c0", nil, &pb.DeliverInputCommand{
		InputId: "t0", Content: "seed", Mode: pb.DeliveryMode_DELIVERY_MODE_AFTER_TURN,
	}); err != nil {
		t.Fatal(err)
	}
	h.waitWire(t)

	const total = 24
	for i := range total {
		id := fmt.Sprintf("q-%d", i)
		r, err := h.s.Deliver(ctx, "cmd-"+id, &pb.ActorRef{ActorId: "u"}, &pb.DeliverInputCommand{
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
				_ = h.s.WithInputQueue(ctx, func(snap []spi.QueuedInput) (spi.QueueChange, error) {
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

	h.finishTurn(t)
	received := []string{}
	for {
		select {
		case raw := <-h.wireCh:
			received = append(received, raw)
			h.finishTurn(t)
		case <-time.After(150 * time.Millisecond):
			h.s.mu.Lock()
			done := h.s.active == nil && len(h.s.queue) == 0
			h.s.mu.Unlock()
			if done {
				goto finished
			}
		}
	}
finished:
	close(stop)
	wg.Wait()

	mu.Lock()
	want := total - len(withdrawn)
	mu.Unlock()
	if len(received) != want {
		t.Fatalf("ran %d queued turns, want %d (withdrawn=%d)", len(received), want, len(withdrawn))
	}
	for _, raw := range received {
		var text string
		if err := json.Unmarshal([]byte(raw), &text); err != nil || text == "" {
			t.Fatalf("corrupted Claude wire payload: %s", raw)
		}
		for id := range withdrawn {
			if strings.Contains(text, "-"+id+"-") || text == "orig-"+id {
				t.Fatalf("withdrawn input %s was executed: %s", id, raw)
			}
		}
	}
}
