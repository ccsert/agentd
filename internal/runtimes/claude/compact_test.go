package claude

import (
	"testing"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestClaudeCompact(t *testing.T) {
	for _, tc := range []struct {
		scenario, instructions string
	}{
		{scenario: "compact", instructions: " \t "},
		{scenario: "compact-focused", instructions: "  keep decisions\n"},
		{scenario: "compact-busy"},
	} {
		t.Run(tc.scenario, func(t *testing.T) {
			s := openFake(t, tc.scenario, &pb.RunSpec{Prompt: "initial"}, nil, "")
			if !s.EffectiveCapabilities().GetSupportsCompact() {
				t.Fatal("Claude did not advertise compaction")
			}
			if tc.scenario == "compact-busy" {
				result, err := s.Compact(t.Context(), "busy-id", "do not dispatch")
				if err != nil || result.GetCommandId() != "busy-id" || result.GetAccepted() ||
					result.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_BUSY {
					t.Fatalf("busy compact: %v, %v", result, err)
				}
				if err := s.Abort(t.Context(), "finish initial turn"); err != nil {
					t.Fatal(err)
				}
			}
			waitControl(t, s, pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED)
			result, err := s.Compact(t.Context(), "compact-id", tc.instructions)
			if err != nil || !result.GetAccepted() || result.GetCommandId() != "compact-id" || result.GetRunId() != "logical-run" ||
				result.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_STARTED {
				t.Fatalf("idle compact: %v, %v", result, err)
			}
			ack := waitControl(t, s, pb.ControlEventKind_CONTROL_EVENT_KIND_DELIVERY_ACK)
			if ack.GetCommandId() != result.GetCommandId() || ack.GetDeliveryStatus() != result.GetDeliveryStatus() {
				t.Fatalf("unexpected compact acknowledgment: %v", ack)
			}
			waitNative(t, s, "compact_received")
			if ended := waitControl(t, s, pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED); ended.GetCommandId() != result.GetCommandId() {
				t.Fatalf("unexpected compact turn completion: %v", ended)
			}
		})
	}
}

func (c fakeCLI) compact(scenario string) error {
	if scenario == "compact-busy" {
		if _, err := c.request("interrupt"); err != nil {
			return err
		}
	}
	c.emit(resultFrame)
	want := "/compact"
	if scenario == "compact-focused" {
		want += " keep decisions"
	}
	if err := c.user(want); err != nil {
		return err
	}
	c.emit(`{"type":"compact_received"}`)
	return nil
}
