package acp

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestACPStructuredInput(t *testing.T) {
	parts := []*pb.InputPart{
		{Kind: "text", Text: "Inspect this"},
		{Kind: "image", DataBase64: "aW1hZ2U=", MimeType: "image/jpeg", Uri: "https://example.invalid/source.jpg", Label: "Screenshot"},
		{Kind: "image", Uri: "https://example.invalid/link.png", MimeType: "image/png", Label: "Link"},
		{Kind: "file_ref", Path: "src/example.go", StartLine: 2, EndLine: 5, Label: "Example"},
	}
	s, records := openFake(t, "multimodal", false, &pb.RunSpec{InputId: "initial", Prompt: "Initial", InputParts: parts}, nil)
	const blocks = `{"type":"text","text":"Inspect this"},{"data":"aW1hZ2U=","mimeType":"image/jpeg","type":"image","uri":"https://example.invalid/source.jpg"},{"mimeType":"image/png","name":"Link","type":"resource_link","uri":"https://example.invalid/link.png"},{"type":"text","text":"[file: src/example.go:2-5] Example"}`
	assertPromptBlocks(t, records, `[{"type":"text","text":"Initial"},`+blocks+"]")
	if ev := records.control(turnEnded); ev.GetInputId() != "initial" || ev.GetFailure() != nil {
		t.Fatalf("initial prompt: %v", ev)
	}
	res, err := s.Deliver(t.Context(), "follow", nil, &pb.DeliverInputCommand{InputId: "follow", Parts: parts, Mode: whenIdle})
	if err != nil || res.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_STARTED {
		t.Fatalf("follow-up delivery: %v, %v", res, err)
	}
	assertPromptBlocks(t, records, "["+blocks+"]")
	if ev := records.control(turnEnded); ev.GetInputId() != "follow" || ev.GetFailure() != nil {
		t.Fatalf("follow-up prompt: %v", ev)
	}
	const userInput = pb.SemanticEventKind_SEMANTIC_EVENT_KIND_USER_INPUT
	var summaries, ids []string
	for _, r := range records.log {
		if event := r.GetSemanticEvent(); event.GetKind() == userInput {
			summaries = append(summaries, event.GetText())
			ids = append(ids, event.GetAttributes()["input_id"])
		}
	}
	want := "Inspect this\n[image] Screenshot\n[image] Link\n[file: src/example.go:2-5] Example"
	if len(summaries) != 2 || summaries[0] != "Initial\n"+want || summaries[1] != want {
		t.Fatalf("user input summaries: %q", summaries)
	}
	if ids[0] != "initial" || ids[1] != "follow" {
		t.Fatalf("user input IDs: %q", ids)
	}
	assertClose(t, s, records)
}

func TestACPRejectsUnsupportedImages(t *testing.T) {
	parts := []*pb.InputPart{{Kind: "image", DataBase64: "aW1hZ2U="}}
	d := fakeDriver(t, "unsupported", false)
	s, err := d.OpenSession(t.Context(), spi.OpenRequest{Spec: &pb.RunSpec{InputParts: parts}})
	if err == nil {
		s.Close(t.Context(), true)
		t.Fatal("initial image accepted without image capability")
	}
	if !strings.Contains(err.Error(), "did not advertise image") {
		t.Fatal(err)
	}

	idle, records := openFake(t, "unsupported", false, &pb.RunSpec{}, nil)
	res, err := idle.Deliver(t.Context(), "image", nil, &pb.DeliverInputCommand{Parts: parts, Mode: whenIdle})
	if err != nil || res.GetAccepted() || res.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED ||
		res.GetFailure().GetCode() != pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION {
		t.Fatalf("unsupported follow-up image: %v, %v", res, err)
	}
	assertClose(t, idle, records)
}

func assertPromptBlocks(t *testing.T, records *recordReader, expected string) {
	t.Helper()
	record := records.waitFor(func(r *pb.RecordEnvelope) bool {
		return r.GetSemanticEvent().GetKind() == pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA
	})
	raw := record.GetSemanticEvent().GetText()
	var got, want []map[string]string
	if err := json.Unmarshal([]byte(raw), &got); err != nil {
		t.Fatalf("fake ACP agent returned invalid blocks: %v", err)
	}
	if err := json.Unmarshal([]byte(expected), &want); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("prompt blocks = %s, want %s", raw, expected)
	}
}
