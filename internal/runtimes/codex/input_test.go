package codex

import (
	"encoding/json"
	"testing"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

const codexAttachmentItems = `{"type":"text","text":"Inspect this"},{"type":"image","url":"data:image/png;base64,aW1hZ2U="},{"type":"image","url":"https://example.invalid/image.png"},{"type":"localImage","path":"images/example.png"},{"type":"text","text":"[file_ref] src/example.go (lines 2-5) Example"}`

func TestCodexStructuredInput(t *testing.T) {
	parts := []*pb.InputPart{
		{Kind: "text", Text: "Inspect this"},
		{Kind: "image", DataBase64: "aW1hZ2U=", Label: "Screenshot"},
		{Kind: "image", Uri: "https://example.invalid/image.png"},
		{Kind: "image", Path: "images/example.png"},
		{Kind: "file_ref", Path: "src/example.go", StartLine: 2, EndLine: 5, Label: "Example"},
	}
	s := openFake(t, fakeDriver(t, "multimodal"), &pb.RunSpec{InputId: "first", InputParts: parts}, nil)
	r := &eventReader{t: t, ch: s.Events()}
	const userInput = pb.SemanticEventKind_SEMANTIC_EVENT_KIND_USER_INPUT
	const summary = "Inspect this\n[image] Screenshot\n[image]\n[image]\n[file_ref] src/example.go (lines 2-5) Example"
	if got := r.semantic(userInput, summary).GetSemanticEvent().GetAttributes()["input_id"]; got != "first" {
		t.Fatalf("initial input ID = %q", got)
	}
	res, err := s.Deliver(t.Context(), "steer", &pb.ActorRef{ActorId: "sender"}, &pb.DeliverInputCommand{
		InputId: "steer", Content: "Follow-up", Parts: parts, Mode: pb.DeliveryMode_DELIVERY_MODE_NOW,
	})
	if err != nil || res.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_INJECTED {
		t.Fatalf("multimodal steer: %v, %v", res, err)
	}
	event := r.semantic(userInput, "Follow-up\n"+summary)
	if event.GetTurnId() != "turn-1" || event.GetSemanticEvent().GetSender().GetActorId() != "sender" ||
		event.GetSemanticEvent().GetAttributes()["input_id"] != "steer" {
		t.Fatalf("steer user input: %v", event)
	}
}

func (s *fakeServer) expectTurnInput(msg rpcMessage, expected string) {
	s.t.Helper()
	var p struct{ Input json.RawMessage }
	if err := json.Unmarshal(msg.Params, &p); err != nil || string(p.Input) != expected {
		s.t.Fatalf("%s input = %s, want %s (%v)", msg.Method, p.Input, expected, err)
	}
}
