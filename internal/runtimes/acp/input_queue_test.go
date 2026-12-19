package acp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"agentd.dev/agentd/internal/runtimes"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	acpsdk "github.com/coder/acp-go-sdk"
)

type acpQueueAgent struct {
	acpsdk.Agent
	reqCh   chan string
	release chan struct{}
}

func (a *acpQueueAgent) Prompt(ctx context.Context, params acpsdk.PromptRequest) (acpsdk.PromptResponse, error) {
	raw, err := json.Marshal(params.Prompt)
	if err != nil {
		return acpsdk.PromptResponse{}, err
	}
	a.reqCh <- string(raw)
	select {
	case <-a.release:
		return acpsdk.PromptResponse{StopReason: acpsdk.StopReasonEndTurn}, nil
	case <-ctx.Done():
		return acpsdk.PromptResponse{StopReason: acpsdk.StopReasonCancelled}, nil
	}
}

type acpQueueHarness struct {
	s        *acpSession
	reqCh    chan string
	release  chan struct{}
	records  []*pb.RecordEnvelope
	recordMu sync.Mutex
	closeFn  func()
}

func newACPQueueHarness(t *testing.T) *acpQueueHarness {
	t.Helper()
	agentIn, clientOut := io.Pipe()
	clientIn, agentOut := io.Pipe()
	runCtx, cancel := context.WithCancel(context.Background())

	s := &acpSession{
		streamID:       "stream-acp",
		nativeID:       "root",
		imageSupported: true,
		diagnostics:    runtimes.NewDiagnosticScrubber(&pb.RunSpec{}),
		stderr:         &runtimes.StderrTail{},
		records:        newRecordStream("stream-acp"),
		cancel:         cancel,
		stopping:       make(chan struct{}),
		finished:       make(chan struct{}),
		wake:           make(chan struct{}, 1),
		action:         make(chan struct{}, 1),
		runState:       pb.RunState_RUN_STATE_SUCCEEDED,
		caps:           &pb.RuntimeCapabilities{SupportsWithdraw: true, SupportsImageInput: true},
		interactions:   make(map[string]*pendingInteraction),
		children:       make(map[acpsdk.SessionId]childSession),
		tools:          make(map[toolKey]toolState),
	}
	discard := slog.New(slog.NewTextHandler(io.Discard, nil))
	s.conn = sessionConn{acpsdk.NewConnection(s.handleClientRequest, clientOut, clientIn)}
	s.conn.SetLogger(discard)
	agent := &acpQueueAgent{
		reqCh:   make(chan string, 64),
		release: make(chan struct{}, 64),
	}
	agentConn := acpsdk.NewAgentSideConnection(agent, agentOut, agentIn)
	agentConn.SetLogger(discard)
	s.lifecycle.Add(1)
	go s.runPrompts(runCtx)

	h := &acpQueueHarness{
		s:       s,
		reqCh:   agent.reqCh,
		release: agent.release,
	}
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
			s.mu.Lock()
			if !s.closing {
				s.stopLocked()
			}
			s.mu.Unlock()
			_ = clientOut.Close()
			_ = agentOut.Close()
			_ = agentIn.Close()
			_ = clientIn.Close()
			<-s.conn.Done()
			<-agentConn.Done()
			s.lifecycle.Wait()
			s.mu.Lock()
			records := s.records
			records.finish()
			s.mu.Unlock()
			records.wg.Wait()
			<-drained
		})
	}
	t.Cleanup(h.closeFn)
	return h
}

func (h *acpQueueHarness) waitPrompt(t *testing.T) string {
	t.Helper()
	select {
	case raw := <-h.reqCh:
		return raw
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for ACP session/prompt")
		return ""
	}
}

func (h *acpQueueHarness) seq() uint64 {
	h.s.records.mu.Lock()
	defer h.s.records.mu.Unlock()
	return h.s.records.seq
}

func TestACPInputQueueEditMoveWithdrawAndAttachments(t *testing.T) {
	h := newACPQueueHarness(t)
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
	assertACPBlocksEqual(t, h.waitPrompt(t), `[{"type":"text","text":"active"}]`)

	alice := &pb.ActorRef{ActorId: "alice", DisplayName: "Alice"}
	bob := &pb.ActorRef{ActorId: "bob", DisplayName: "Bob"}
	imgParts := []*pb.InputPart{
		{Kind: "text", Text: "Inspect"},
		{Kind: "image", DataBase64: "RAW_ACP_BASE64_SECRET", MimeType: "image/jpeg", Uri: "https://user:pass@example.invalid/raw.jpg?token=sec", Label: "Shot"},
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

	eventsBeforeOps := h.seq()

	// Inspect snapshot: preserves order, ids, senders, hides raw attachment payloads.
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
		for _, leaked := range []string{"RAW_ACP_BASE64_SECRET", "raw.jpg", "user:pass", "token=sec"} {
			if strings.Contains(snap[1].Text, leaked) {
				t.Fatalf("snapshot leaked %q in %q", leaked, snap[1].Text)
			}
		}
		if !strings.Contains(snap[1].Text, "[image] Shot") {
			t.Fatalf("missing image summary in %q", snap[1].Text)
		}
		if snap[2].InputID != "in-3" || snap[2].Text != "part-text" || !snap[2].Editable {
			t.Fatalf("bad snap[2]: %+v", snap[2])
		}
		return spi.QueueChange{}, nil
	}); err != nil {
		t.Fatal(err)
	}

	// Reject editing attachment item even if callback mutates snapshot.Editable.
	if err := h.s.WithInputQueue(ctx, func(snap []spi.QueuedInput) (spi.QueueChange, error) {
		snap[1].Editable = true
		return spi.QueueChange{Kind: "edit", Index: 1, Text: "tampered"}, nil
	}); err == nil {
		t.Fatal("expected attachment edit error")
	}

	// Edit plain text and text-only InputPart entries.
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
		t.Fatalf("queue operations emitted unexpected events: before=%d after=%d", eventsBeforeOps, h.seq())
	}

	// Release active turn and verify real serialized Prompt blocks for in-2, in-3, in-1.
	h.release <- struct{}{}
	w1 := h.waitPrompt(t)
	assertACPBlocksEqual(t, w1, `[{"type":"text","text":"with-img"},{"type":"text","text":"Inspect"},{"type":"image","data":"RAW_ACP_BASE64_SECRET","mimeType":"image/jpeg","uri":"https://user:pass@example.invalid/raw.jpg?token=sec"},{"type":"text","text":"[file: src/app.go:2-5] App"}]`)
	h.release <- struct{}{}
	w2 := h.waitPrompt(t)
	assertACPBlocksEqual(t, w2, `[{"type":"text","text":"edited-3"}]`)
	h.release <- struct{}{}
	w3 := h.waitPrompt(t)
	assertACPBlocksEqual(t, w3, `[{"type":"text","text":"edited-1"}]`)
	h.release <- struct{}{}

	deadline := time.Now().Add(3 * time.Second)
	for {
		h.s.mu.Lock()
		idle := h.s.active == nil && len(h.s.queue) == 0
		h.s.mu.Unlock()
		if idle {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for ACP prompts to settle")
		}
		time.Sleep(5 * time.Millisecond)
	}

	h.recordMu.Lock()
	var userInputs []*pb.SemanticEvent
	var started []*pb.ControlEvent
	for _, rec := range h.records {
		if se := rec.GetSemanticEvent(); se.GetKind() == pb.SemanticEventKind_SEMANTIC_EVENT_KIND_USER_INPUT {
			userInputs = append(userInputs, se)
		}
		if ce := rec.GetControlEvent(); ce.GetKind() == pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED {
			started = append(started, ce)
		}
	}
	h.recordMu.Unlock()

	if len(userInputs) != 4 || len(started) != 4 {
		t.Fatalf("expected 4 turns, got userInputs=%d started=%d", len(userInputs), len(started))
	}
	if started[1].GetInputId() != "in-2" || started[1].GetSender().GetActorId() != "bob" ||
		started[2].GetInputId() != "in-3" || started[2].GetSender().GetActorId() != "alice" ||
		started[3].GetInputId() != "in-1" || started[3].GetSender().GetActorId() != "alice" {
		t.Fatalf("TURN_STARTED identity mismatch: %v", started)
	}
	if userInputs[2].GetText() != "edited-3" || userInputs[3].GetText() != "edited-1" {
		t.Fatalf("USER_INPUT text mismatch: %v", userInputs)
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

func assertACPBlocksEqual(t *testing.T, gotRaw, wantRaw string) {
	t.Helper()
	var got, want []map[string]any
	if err := json.Unmarshal([]byte(gotRaw), &got); err != nil {
		t.Fatalf("unmarshal got %s: %v", gotRaw, err)
	}
	if err := json.Unmarshal([]byte(wantRaw), &want); err != nil {
		t.Fatalf("unmarshal want %s: %v", wantRaw, err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("ACP blocks = %s, want %s", gotRaw, wantRaw)
	}
}

func TestACPInputQueueConcurrentDequeueRace(t *testing.T) {
	h := newACPQueueHarness(t)
	ctx := t.Context()

	if _, err := h.s.Deliver(ctx, "c0", nil, &pb.DeliverInputCommand{
		InputId: "t0", Content: "seed", Mode: pb.DeliveryMode_DELIVERY_MODE_AFTER_TURN,
	}); err != nil {
		t.Fatal(err)
	}
	h.waitPrompt(t)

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

	h.release <- struct{}{}
	received := []string{}
	for {
		select {
		case raw := <-h.reqCh:
			received = append(received, raw)
			h.release <- struct{}{}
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
		t.Fatalf("ran %d queued prompts, want %d (withdrawn=%d)", len(received), want, len(withdrawn))
	}
	for _, raw := range received {
		var blocks []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		}
		if err := json.Unmarshal([]byte(raw), &blocks); err != nil || len(blocks) != 1 || blocks[0].Text == "" {
			t.Fatalf("corrupted ACP prompt payload: %s", raw)
		}
		for id := range withdrawn {
			if strings.Contains(blocks[0].Text, "-"+id+"-") || blocks[0].Text == "orig-"+id {
				t.Fatalf("withdrawn input %s was executed: %s", id, raw)
			}
		}
	}
}
