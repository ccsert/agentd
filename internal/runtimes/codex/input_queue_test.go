package codex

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

type codexQueueHarness struct {
	t        *testing.T
	s        *session
	reqCh    chan codexTurnWire
	release  chan struct{}
	closeFn  func()
	records  []*pb.RecordEnvelope
	recordMu sync.Mutex
	drainEnd chan struct{}
}

type codexTurnWire struct {
	TurnID string
	Input  string
}

func newCodexQueueHarness(t *testing.T) *codexQueueHarness {
	t.Helper()
	serverIn, clientOut := io.Pipe()
	clientIn, serverOut := io.Pipe()
	s := newSession(spi.OpenRequest{Spec: &pb.RunSpec{RunId: "run-1", SessionId: "sess-1"}})
	s.nativeID = "root"

	h := &codexQueueHarness{
		t:        t,
		s:        s,
		reqCh:    make(chan codexTurnWire, 64),
		release:  make(chan struct{}, 64),
		drainEnd: make(chan struct{}),
	}

	s.workers.Go(func() { s.writeLoop(clientOut) })
	s.workers.Go(func() { s.readLoop(clientIn) })
	s.workers.Go(s.dispatchQueue)

	var srvWG sync.WaitGroup
	srvWG.Go(func() {
		dec := json.NewDecoder(serverIn)
		enc := json.NewEncoder(serverOut)
		var outMu sync.Mutex
		send := func(v any) error {
			outMu.Lock()
			defer outMu.Unlock()
			return enc.Encode(v)
		}
		turnNum := 0
		for {
			var msg rpcMessage
			if err := dec.Decode(&msg); err != nil {
				return
			}
			if msg.Method != "turn/start" {
				continue
			}
			var p struct {
				Input json.RawMessage `json:"input"`
			}
			if err := json.Unmarshal(msg.Params, &p); err != nil {
				t.Errorf("decode turn/start params: %v", err)
				return
			}
			turnNum++
			turnID := fmt.Sprintf("turn-%d", turnNum)
			_ = send(map[string]any{
				"method": "turn/started",
				"params": map[string]any{"threadId": "root", "turn": map[string]string{"id": turnID, "status": "inProgress"}},
			})
			_ = send(map[string]any{
				"id":     msg.ID,
				"result": map[string]any{"turn": map[string]string{"id": turnID, "status": "inProgress"}},
			})
			h.reqCh <- codexTurnWire{TurnID: turnID, Input: string(p.Input)}
			select {
			case <-h.release:
			case <-s.stop:
				return
			}
			_ = send(map[string]any{
				"method": "turn/completed",
				"params": map[string]any{"threadId": "root", "turn": map[string]string{"id": turnID, "status": "completed"}},
			})
		}
	})

	go func() {
		defer close(h.drainEnd)
		for rec := range s.Events() {
			h.recordMu.Lock()
			h.records = append(h.records, rec)
			h.recordMu.Unlock()
		}
	}()

	var closeOnce sync.Once
	h.closeFn = func() {
		closeOnce.Do(func() {
			s.requestStop(stopReason{force: true})
			_ = clientOut.Close()
			_ = serverOut.Close()
			_ = serverIn.Close()
			_ = clientIn.Close()
			srvWG.Wait()
			s.workers.Wait()
			s.finish(nil)
			<-h.drainEnd
		})
	}
	t.Cleanup(h.closeFn)
	return h
}

func (h *codexQueueHarness) waitTurn(t *testing.T) codexTurnWire {
	t.Helper()
	select {
	case req := <-h.reqCh:
		return req
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for codex turn/start")
		return codexTurnWire{}
	}
}

func (h *codexQueueHarness) seq() uint64 {
	h.s.mu.Lock()
	defer h.s.mu.Unlock()
	return h.s.seq
}

func TestCodexInputQueueEditMoveWithdrawAndAttachments(t *testing.T) {
	h := newCodexQueueHarness(t)
	ctx := t.Context()

	// Empty queue is a valid side-effect-free read.
	beforeEvents := h.seq()
	if err := h.s.WithInputQueue(ctx, func(snap []spi.QueuedInput) (spi.QueueChange, error) {
		if len(snap) != 0 {
			t.Fatalf("expected empty queue, got %+v", snap)
		}
		return spi.QueueChange{}, nil
	}); err != nil {
		t.Fatalf("empty queue read failed: %v", err)
	}
	if h.seq() != beforeEvents {
		t.Fatal("WithInputQueue must not emit extra events")
	}

	// Start active turn so subsequent deliveries queue locally.
	res, err := h.s.Deliver(ctx, "cmd-0", &pb.ActorRef{ActorId: "u0"}, &pb.DeliverInputCommand{
		InputId: "in-0", Content: "active-turn", Mode: pb.DeliveryMode_DELIVERY_MODE_AFTER_TURN,
	})
	if err != nil || res.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_STARTED {
		t.Fatalf("start active turn: %v %v", res, err)
	}
	first := h.waitTurn(t)
	if first.Input != `[{"type":"text","text":"active-turn"}]` {
		t.Fatalf("unexpected active turn wire input: %s", first.Input)
	}

	alice := &pb.ActorRef{ActorId: "alice", DisplayName: "Alice"}
	bob := &pb.ActorRef{ActorId: "bob", DisplayName: "Bob"}
	imgParts := []*pb.InputPart{
		{Kind: "text", Text: "Inspect"},
		{Kind: "image", DataBase64: "RAW_CODEX_BASE64_SECRET", MimeType: "image/png", Label: "Shot"},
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
	deliverQueued("cmd-3", "in-3", alice, "", []*pb.InputPart{{Kind: "text", Text: "part-text"}})
	deliverQueued("cmd-4", "in-4", bob, "drop-via-queue", nil)
	deliverQueued("cmd-5", "in-5", alice, "drop-via-legacy", nil)

	eventsBeforeQueueOps := h.seq()

	// Snapshot preserves order, ids, senders, editability, and hides raw attachment payloads.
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
		if strings.Contains(snap[1].Text, "RAW_CODEX_BASE64_SECRET") || !strings.Contains(snap[1].Text, "[image] Shot") {
			t.Fatalf("bad attachment snapshot text: %q", snap[1].Text)
		}
		if snap[2].InputID != "in-3" || snap[2].Text != "part-text" || !snap[2].Editable {
			t.Fatalf("bad snap[2]: %+v", snap[2])
		}
		return spi.QueueChange{}, nil
	}); err != nil {
		t.Fatalf("snapshot read failed: %v", err)
	}

	// Reject editing attachment item (even if callback tampers with Editable).
	if err := h.s.WithInputQueue(ctx, func(snap []spi.QueuedInput) (spi.QueueChange, error) {
		snap[1].Editable = true
		return spi.QueueChange{Kind: "edit", Index: 1, Text: "tampered"}, nil
	}); err == nil {
		t.Fatal("expected attachment edit to fail")
	}

	// Edit plain text entries (both direct content and text-only InputPart).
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

	// Withdraw in-4 via WithInputQueue; move attachment in-2 up to front; move in-1 down after in-3.
	if err := h.s.WithInputQueue(ctx, func([]spi.QueuedInput) (spi.QueueChange, error) {
		return spi.QueueChange{Kind: "withdraw", Index: 3}, nil
	}); err != nil {
		t.Fatalf("withdraw in-4 failed: %v", err)
	}
	if err := h.s.WithInputQueue(ctx, func([]spi.QueuedInput) (spi.QueueChange, error) {
		return spi.QueueChange{Kind: "up", Index: 1}, nil
	}); err != nil {
		t.Fatalf("move up in-2 failed: %v", err)
	}
	if err := h.s.WithInputQueue(ctx, func([]spi.QueuedInput) (spi.QueueChange, error) {
		return spi.QueueChange{Kind: "down", Index: 1}, nil
	}); err != nil {
		t.Fatalf("move down in-1 failed: %v", err)
	}

	// Legacy Withdraw still works after WithInputQueue mutations.
	if err := h.s.Withdraw(ctx, "in-5"); err != nil {
		t.Fatalf("legacy withdraw failed: %v", err)
	}

	// Bounds checks fail cleanly without mutating order.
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
	if h.seq() != eventsBeforeQueueOps {
		t.Fatalf("queue operations emitted unexpected events: before=%d after=%d", eventsBeforeQueueOps, h.seq())
	}

	// Expected execution order now: in-2 (with full attachment), in-3 (edited-3), in-1 (edited-1).
	h.release <- struct{}{} // finish active turn 0
	w1 := h.waitTurn(t)
	wantImgWire := `[{"type":"text","text":"with-img"},{"type":"text","text":"Inspect"},{"type":"image","url":"data:image/png;base64,RAW_CODEX_BASE64_SECRET"},{"type":"text","text":"[file_ref] src/app.go (lines 2-5) App"}]`
	if w1.Input != wantImgWire {
		t.Fatalf("moved attachment wire = %s, want %s", w1.Input, wantImgWire)
	}
	h.release <- struct{}{}
	w2 := h.waitTurn(t)
	if w2.Input != `[{"type":"text","text":"edited-3"}]` {
		t.Fatalf("edited text-part wire = %s", w2.Input)
	}
	h.release <- struct{}{}
	w3 := h.waitTurn(t)
	if w3.Input != `[{"type":"text","text":"edited-1"}]` {
		t.Fatalf("edited plain wire = %s", w3.Input)
	}
	h.release <- struct{}{}

	// Wait until queue drained and idle, then verify USER_INPUT & DELIVERY_ACK preserved id/sender/command.
	deadline := time.Now().Add(3 * time.Second)
	for {
		h.s.mu.Lock()
		idle := h.s.active == nil && h.s.starting == nil && len(h.s.queue) == 0
		h.s.mu.Unlock()
		if idle {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for codex turns to settle")
		}
		time.Sleep(5 * time.Millisecond)
	}

	h.recordMu.Lock()
	var userInputs []*pb.SemanticEvent
	var startedAcks []*pb.ControlEvent
	for _, rec := range h.records {
		if se := rec.GetSemanticEvent(); se.GetKind() == pb.SemanticEventKind_SEMANTIC_EVENT_KIND_USER_INPUT {
			userInputs = append(userInputs, se)
		}
		if ce := rec.GetControlEvent(); ce.GetKind() == pb.ControlEventKind_CONTROL_EVENT_KIND_DELIVERY_ACK &&
			ce.GetDeliveryStatus() == pb.DeliveryStatus_DELIVERY_STATUS_STARTED {
			startedAcks = append(startedAcks, ce)
		}
	}
	h.recordMu.Unlock()

	if len(userInputs) != 4 {
		t.Fatalf("expected 4 USER_INPUT events, got %d", len(userInputs))
	}
	if userInputs[1].GetAttributes()["input_id"] != "in-2" || userInputs[1].GetSender().GetActorId() != "bob" {
		t.Fatalf("moved attachment USER_INPUT lost identity: %v", userInputs[1])
	}
	if userInputs[2].GetAttributes()["input_id"] != "in-3" || userInputs[2].GetText() != "edited-3" || userInputs[2].GetSender().GetActorId() != "alice" {
		t.Fatalf("edited in-3 USER_INPUT mismatch: %v", userInputs[2])
	}
	if userInputs[3].GetAttributes()["input_id"] != "in-1" || userInputs[3].GetText() != "edited-1" || userInputs[3].GetSender().GetActorId() != "alice" {
		t.Fatalf("edited in-1 USER_INPUT mismatch: %v", userInputs[3])
	}
	// Verify command_id was preserved on the started delivery acks for dequeued items.
	cmdByInput := map[string]string{}
	for _, ack := range startedAcks {
		cmdByInput[ack.GetInputId()] = ack.GetCommandId()
	}
	if cmdByInput["in-2"] != "cmd-2" || cmdByInput["in-3"] != "cmd-3" || cmdByInput["in-1"] != "cmd-1" {
		t.Fatalf("command IDs not preserved across queue ops: %v", cmdByInput)
	}

	// Cancelled context and closed/parked states are rejected.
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
	}); !errors.Is(err, errSessionClosed) {
		t.Fatalf("expected errSessionClosed when parked, got %v", err)
	}
	h.s.mu.Lock()
	h.s.parked = false
	h.s.mu.Unlock()

	h.closeFn()
	if err := h.s.WithInputQueue(ctx, func([]spi.QueuedInput) (spi.QueueChange, error) {
		return spi.QueueChange{}, nil
	}); !errors.Is(err, errSessionClosed) {
		t.Fatalf("expected errSessionClosed after close, got %v", err)
	}
}

func TestCodexInputQueueConcurrentDequeueRace(t *testing.T) {
	h := newCodexQueueHarness(t)
	ctx := t.Context()

	if _, err := h.s.Deliver(ctx, "c0", nil, &pb.DeliverInputCommand{
		InputId: "t0", Content: "seed", Mode: pb.DeliveryMode_DELIVERY_MODE_AFTER_TURN,
	}); err != nil {
		t.Fatal(err)
	}
	h.waitTurn(t)

	const total = 24
	for i := range total {
		id := fmt.Sprintf("q-%d", i)
		res, err := h.s.Deliver(ctx, "cmd-"+id, &pb.ActorRef{ActorId: "u"}, &pb.DeliverInputCommand{
			InputId: id, Content: "orig-" + id, Mode: pb.DeliveryMode_DELIVERY_MODE_AFTER_TURN,
		})
		if err != nil || res.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_QUEUED_LOCAL_WAL {
			t.Fatalf("enqueue %s: %v %v", id, res, err)
		}
	}

	var mu sync.Mutex
	withdrawn := map[string]bool{}
	edited := map[string]string{}

	stopMutators := make(chan struct{})
	var wg sync.WaitGroup
	for g := range 4 {
		wg.Go(func() {
			step := 0
			for {
				select {
				case <-stopMutators:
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
						newText := fmt.Sprintf("edited-%s-%d-%d", snap[idx].InputID, g, step)
						mu.Lock()
						edited[snap[idx].InputID] = newText
						mu.Unlock()
						return spi.QueueChange{Kind: "edit", Index: idx, Text: newText}, nil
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

	// Drain turns rapidly while mutators race with dispatchQueue.
	h.release <- struct{}{}
	received := []string{}
	for {
		select {
		case req := <-h.reqCh:
			received = append(received, req.Input)
			h.release <- struct{}{}
		case <-time.After(150 * time.Millisecond):
			h.s.mu.Lock()
			done := h.s.active == nil && h.s.starting == nil && len(h.s.queue) == 0
			h.s.mu.Unlock()
			if done {
				goto finished
			}
		}
	}
finished:
	close(stopMutators)
	wg.Wait()

	mu.Lock()
	expectedRan := total - len(withdrawn)
	mu.Unlock()
	if len(received) != expectedRan {
		t.Fatalf("ran %d queued turns, want %d (withdrawn=%d)", len(received), expectedRan, len(withdrawn))
	}
	for _, raw := range received {
		var items []turnInputItem
		if err := json.Unmarshal([]byte(raw), &items); err != nil || len(items) != 1 || items[0].Text == nil || *items[0].Text == "" {
			t.Fatalf("corrupted serialized turn input: %s", raw)
		}
		for id := range withdrawn {
			if strings.Contains(*items[0].Text, "-"+id+"-") || *items[0].Text == "orig-"+id {
				t.Fatalf("withdrawn input %s was executed: %s", id, raw)
			}
		}
	}
}
