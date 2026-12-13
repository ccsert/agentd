package claude

import (
	"encoding/json"
	"fmt"
	"testing"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

const claudeInitialBlocks = `[{"type":"text","text":"Initial"},{"type":"text","text":"Inspect this"},{"type":"image","source":{"type":"base64","media_type":"image/png","data":"aW1hZ2U="}},{"type":"text","text":"[file_ref] src/example.go (lines 2-5) Example"}]`
const claudeFollowBlocks = `[{"type":"text","text":"Follow-up"},{"type":"image","source":{"type":"base64","media_type":"image/png","data":"aW1hZ2U="}},{"type":"image","source":{"type":"url","url":"https://example.invalid/image.png"}},{"type":"text","text":"[file_ref] src/example.go (lines 2-5) Example"}]`

func TestClaudeStructuredInput(t *testing.T) {
	image := &pb.InputPart{Kind: "image", DataBase64: "aW1hZ2U=", Label: "Screenshot"}
	file := &pb.InputPart{Kind: "file_ref", Path: "src/example.go", StartLine: 2, EndLine: 5, Label: "Example"}
	for _, tc := range []struct {
		scenario, initial, content, summary string
		initialParts, parts                 []*pb.InputPart
	}{
		{scenario: "input-text", initial: "initial", content: "follow-up", summary: "follow-up"},
		{scenario: "input-multimodal", initial: "Initial",
			initialParts: []*pb.InputPart{{Kind: "text", Text: "Inspect this"}, image, file},
			parts:        []*pb.InputPart{{Kind: "text", Text: "Follow-up"}, image, {Kind: "image", Uri: "https://example.invalid/image.png"}, file},
			summary:      "Follow-up\n[image] Screenshot\n[image]\n[file_ref] src/example.go (lines 2-5) Example"},
	} {
		t.Run(tc.scenario, func(t *testing.T) {
			s := openFake(t, tc.scenario, &pb.RunSpec{Prompt: tc.initial, InputParts: tc.initialParts}, nil, "")
			waitControl(t, s, pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED)
			res, err := s.Deliver(t.Context(), "follow-up", nil, &pb.DeliverInputCommand{
				InputId: "follow-up", Content: tc.content, Parts: tc.parts, Mode: pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE,
			})
			if err != nil || res.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_STARTED {
				t.Fatalf("follow-up delivery: %v, %v", res, err)
			}
			echo := until(t, s, func(r *pb.RecordEnvelope) bool {
				return r.GetSemanticEvent().GetKind() == pb.SemanticEventKind_SEMANTIC_EVENT_KIND_USER_INPUT &&
					r.GetSemanticEvent().GetText() == tc.summary
			})
			if got := echo.GetSemanticEvent().GetAttributes()["input_id"]; got != "follow-up" {
				t.Fatalf("follow-up input ID = %q", got)
			}
			waitControl(t, s, pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED)
			assertClosed(t, s, false, pb.RunState_RUN_STATE_SUCCEEDED, pb.FailureCode_FAILURE_CODE_UNSPECIFIED)
		})
	}
}

func (c fakeCLI) expectUserContent(expected string) error {
	var in struct {
		Type    string
		Message struct {
			Role    string
			Content json.RawMessage
		}
	}
	if err := c.d.Decode(&in); err != nil {
		return err
	}
	if in.Type != "user" || in.Message.Role != "user" || string(in.Message.Content) != expected {
		return fmt.Errorf("user content = %s, want %s", in.Message.Content, expected)
	}
	return nil
}
