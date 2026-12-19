package inputqueue

import (
	"errors"
	"strings"
	"testing"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

type testItem struct {
	id, text, wire string
	editable       bool
	sender         *pb.ActorRef
}

func testOps() Ops[testItem] {
	return Ops[testItem]{
		Snapshot: func(in testItem) spi.QueuedInput {
			return spi.QueuedInput{InputID: in.id, Text: in.text, Editable: in.editable, Sender: in.sender}
		},
		Edit: func(in *testItem, text string) error {
			if text == "reject-me" {
				return errors.New("driver rejected edit")
			}
			in.text = text
			in.wire = "wire:" + text
			return nil
		},
	}
}

func TestWithActionsAndBounds(t *testing.T) {
	senderA := &pb.ActorRef{ActorId: "alice", DisplayName: "Alice"}
	senderB := &pb.ActorRef{ActorId: "bob", DisplayName: "Bob"}
	queue := []testItem{
		{id: "1", text: "first", wire: "wire:first", editable: true, sender: senderA},
		{id: "2", text: "[image] shot", wire: "wire:img", editable: false, sender: senderB},
		{id: "3", text: "third", wire: "wire:third", editable: true, sender: senderA},
	}

	// Read-only no-op isolates sender and snapshot mutations.
	if err := With(&queue, testOps(), func(snap []spi.QueuedInput) (spi.QueueChange, error) {
		if len(snap) != 3 || snap[0].InputID != "1" || !snap[0].Editable || snap[1].Editable || snap[2].InputID != "3" {
			t.Fatalf("unexpected snapshot: %+v", snap)
		}
		snap[0].Sender.ActorId = "tampered"
		snap[1].Editable = true
		return spi.QueueChange{}, nil
	}); err != nil {
		t.Fatalf("read failed: %v", err)
	}
	if queue[0].sender.GetActorId() != "alice" || queue[1].editable {
		t.Fatalf("snapshot mutation leaked into queue: %+v", queue)
	}

	// Reject editing non-editable item even if callback mutates snapshot.
	if err := With(&queue, testOps(), func(snap []spi.QueuedInput) (spi.QueueChange, error) {
		snap[1].Editable = true
		return spi.QueueChange{Kind: "edit", Index: 1, Text: "nope"}, nil
	}); err == nil {
		t.Fatal("expected attachment edit to be rejected")
	}
	if queue[1].wire != "wire:img" {
		t.Fatalf("attachment item mutated on rejected edit: %+v", queue[1])
	}

	// Reject blank edit and driver edit error without mutating entry.
	for _, text := range []string{"", " \t\n ", "reject-me"} {
		if err := With(&queue, testOps(), func([]spi.QueuedInput) (spi.QueueChange, error) {
			return spi.QueueChange{Kind: "edit", Index: 0, Text: text}, nil
		}); err == nil {
			t.Fatalf("expected error for edit %q", text)
		}
		if queue[0].text != "first" || queue[0].wire != "wire:first" {
			t.Fatalf("entry mutated on failed edit: %+v", queue[0])
		}
	}

	// Valid plain-text edit preserves id, sender, and order.
	if err := With(&queue, testOps(), func([]spi.QueuedInput) (spi.QueueChange, error) {
		return spi.QueueChange{Kind: "edit", Index: 0, Text: "  updated  "}, nil
	}); err != nil {
		t.Fatalf("edit failed: %v", err)
	}
	if queue[0].id != "1" || queue[0].text != "  updated  " || queue[0].wire != "wire:  updated  " || queue[0].sender.GetActorId() != "alice" {
		t.Fatalf("unexpected edited item: %+v", queue[0])
	}

	// Bounds checks for up/down/index/kind/callback error.
	sentinel := errors.New("stale version")
	if err := With(&queue, testOps(), func([]spi.QueuedInput) (spi.QueueChange, error) {
		return spi.QueueChange{Kind: "withdraw", Index: 0}, sentinel
	}); !errors.Is(err, sentinel) || len(queue) != 3 {
		t.Fatalf("callback error handling failed: err=%v len=%d", err, len(queue))
	}
	for _, change := range []spi.QueueChange{
		{Kind: "up", Index: 0},
		{Kind: "down", Index: 2},
		{Kind: "withdraw", Index: -1},
		{Kind: "withdraw", Index: 3},
		{Kind: "unknown", Index: 0},
	} {
		if err := With(&queue, testOps(), func([]spi.QueuedInput) (spi.QueueChange, error) {
			return change, nil
		}); err == nil {
			t.Fatalf("expected error for %+v", change)
		}
	}

	// Move attachment item up, then down, preserving wire payload and sender.
	if err := With(&queue, testOps(), func([]spi.QueuedInput) (spi.QueueChange, error) {
		return spi.QueueChange{Kind: "up", Index: 1}, nil
	}); err != nil {
		t.Fatalf("move up failed: %v", err)
	}
	if queue[0].id != "2" || queue[0].wire != "wire:img" || queue[0].sender.GetActorId() != "bob" || queue[1].id != "1" {
		t.Fatalf("unexpected order after up: %+v", queue)
	}
	if err := With(&queue, testOps(), func([]spi.QueuedInput) (spi.QueueChange, error) {
		return spi.QueueChange{Kind: "down", Index: 0}, nil
	}); err != nil {
		t.Fatalf("move down failed: %v", err)
	}
	if queue[0].id != "1" || queue[1].id != "2" || queue[2].id != "3" {
		t.Fatalf("unexpected order after down: %+v", queue)
	}

	// Withdraw middle entry preserves order and zeroes vacated tail slot.
	backing := queue[:cap(queue)]
	if err := With(&queue, testOps(), func([]spi.QueuedInput) (spi.QueueChange, error) {
		return spi.QueueChange{Kind: "withdraw", Index: 1}, nil
	}); err != nil {
		t.Fatalf("withdraw failed: %v", err)
	}
	if len(queue) != 2 || queue[0].id != "1" || queue[1].id != "3" || backing[2] != (testItem{}) {
		t.Fatalf("unexpected queue after withdraw: %+v tail=%+v", queue, backing[2])
	}
}

func TestEditableAndSnapshotTextRedactsRawAttachments(t *testing.T) {
	if !Editable(nil) || !Editable([]*pb.InputPart{{Kind: "text", Text: "ok"}}) {
		t.Fatal("plain text inputs should be editable")
	}
	parts := []*pb.InputPart{
		{Kind: "text", Text: "Look closely"},
		{Kind: "image", DataBase64: "RAW_SECRET_BASE64", Uri: "https://user:pass@example.invalid/raw.png?token=xyz", Path: "/private/raw.png", Label: "Shot"},
		{Kind: "file_ref", Path: "src/main.go", StartLine: 10, EndLine: 20, Label: "Main", DataBase64: "RAW_FILE_BYTES"},
		{Kind: "file_ref", Uri: "data:text/plain;base64,U0VDUkVU", Label: "Inline"},
		{Kind: "file_ref", Uri: "https://user:pass@example.invalid/doc.md?sig=secret#frag", StartLine: 3},
	}
	if Editable(parts) {
		t.Fatal("multimodal input must not be editable")
	}
	got := SnapshotText("Header", parts)
	for _, leaked := range []string{"RAW_SECRET_BASE64", "RAW_FILE_BYTES", "U0VDUkVU", "raw.png", "/private/", "user:pass", "token=xyz", "sig=secret", "#frag"} {
		if strings.Contains(got, leaked) {
			t.Fatalf("snapshot leaked raw attachment content %q in %q", leaked, got)
		}
	}
	want := strings.Join([]string{
		"Header",
		"Look closely",
		"[image] Shot",
		"[file_ref] src/main.go:10-20 Main",
		"[file_ref] Inline",
		"[file_ref] https://example.invalid/doc.md:3",
	}, "\n")
	if got != want {
		t.Fatalf("SnapshotText = %q, want %q", got, want)
	}
}
