package core

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"unicode/utf8"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
)

func TestTruncateRecordPayload(t *testing.T) {
	const limit = 103
	raw := strings.Repeat("🛠界\"\\\n\r\t\b\f\x00<&>\u2028\u2029", 20)
	native := &pb.NativeFrame{FrameType: "test`,\"", RawJson: raw}
	truncateRecordPayload(&pb.RecordEnvelope{Payload: &pb.RecordEnvelope_NativeFrame{NativeFrame: native}}, limit)
	if !native.GetTruncated() || native.GetFrameType() != "test`,\"" {
		t.Fatalf("unexpected native frame metadata: %v", native)
	}

	event := &pb.SemanticEvent{ToolCallId: "test-id", ArgumentsJson: raw, ResultJson: raw + "!", Text: raw}
	truncateRecordPayload(&pb.RecordEnvelope{Payload: &pb.RecordEnvelope_SemanticEvent{SemanticEvent: event}}, limit)
	for _, test := range []struct{ json, original string }{{native.RawJson, raw}, {event.ArgumentsJson, raw}, {event.ResultJson, raw + "!"}} {
		var wrapper struct {
			Truncated     bool   `json:"truncated"`
			OriginalBytes int    `json:"original_bytes"`
			Preview       string `json:"preview"`
		}
		if err := json.Unmarshal([]byte(test.json), &wrapper); err != nil || !wrapper.Truncated ||
			wrapper.OriginalBytes != len(test.original) || len(test.json) > limit || !utf8.ValidString(test.json) ||
			wrapper.Preview == "" || !strings.HasPrefix(test.original, wrapper.Preview) {
			t.Fatalf("invalid JSON preview (%v): %q", err, test.json)
		}
	}
	suffix := fmt.Sprintf("\n...[truncated, original %d bytes]", len(raw))
	if event.ToolCallId != "test-id" || len(event.Text) > limit || !utf8.ValidString(event.Text) ||
		!strings.HasSuffix(event.Text, suffix) || !strings.HasPrefix(raw, strings.TrimSuffix(event.Text, suffix)) {
		t.Fatalf("invalid text preview: %q", event.Text)
	}
}

func TestRecordPayloadLimitPreservesSmallFramesAndControl(t *testing.T) {
	const limit = 64
	exact := `"` + strings.Repeat("x", limit-2) + `"`
	for _, rec := range []*pb.RecordEnvelope{
		{Payload: &pb.RecordEnvelope_NativeFrame{NativeFrame: &pb.NativeFrame{RawJson: exact}}},
		{Payload: &pb.RecordEnvelope_SemanticEvent{SemanticEvent: &pb.SemanticEvent{Text: exact, ArgumentsJson: exact, ResultJson: exact}}},
		{Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{Message: exact + exact}}},
	} {
		before := proto.CloneOf(rec)
		if got := testing.AllocsPerRun(100, func() { truncateRecordPayload(rec, limit) }); got != 0 || !proto.Equal(rec, before) {
			t.Fatalf("unchanged record allocated %v times or was mutated: %v", got, rec)
		}
	}
}

func TestRecordPayloadLimitInvalidUTF8(t *testing.T) {
	const limit = 64
	raw := "good\xff" + strings.Repeat("界", limit)
	jsonPreview := truncatedJSON(raw, limit)
	if len(jsonPreview) > limit || !json.Valid([]byte(jsonPreview)) || !strings.Contains(jsonPreview, `"preview":"good"`) {
		t.Fatalf("invalid JSON at minimum limit: %q", jsonPreview)
	}
	event := &pb.SemanticEvent{Text: raw}
	truncateRecordPayload(&pb.RecordEnvelope{Payload: &pb.RecordEnvelope_SemanticEvent{SemanticEvent: event}}, limit)
	if !utf8.ValidString(event.Text) || !strings.HasPrefix(event.Text, "good\n") || len(event.Text) > limit {
		t.Fatalf("invalid UTF-8 at minimum limit: %q", event.Text)
	}
}
