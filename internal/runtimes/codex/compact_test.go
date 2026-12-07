package codex

import (
	"encoding/json"
	"testing"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestCodexCompact(t *testing.T) {
	for _, tc := range []struct {
		scenario, instructions string
		status                 pb.DeliveryStatus
		failure                pb.FailureCode
	}{
		{scenario: "compact", status: pb.DeliveryStatus_DELIVERY_STATUS_STARTED},
		{scenario: "compact-focused", instructions: "keep decisions", status: pb.DeliveryStatus_DELIVERY_STATUS_STARTED},
		{scenario: "compact-unsupported", status: pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED,
			failure: pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION},
	} {
		t.Run(tc.scenario, func(t *testing.T) {
			s := openFake(t, fakeDriver(t, tc.scenario), &pb.RunSpec{RunId: "run"}, nil)
			if !s.EffectiveCapabilities().GetSupportsCompact() {
				t.Fatal("Codex did not advertise compaction")
			}
			result, err := s.(spi.CompactingSession).Compact(t.Context(), "compact-id", tc.instructions)
			if err != nil || result.GetCommandId() != "compact-id" || result.GetRunId() != "run" ||
				result.GetAccepted() != (tc.failure == 0) || result.GetDeliveryStatus() != tc.status ||
				result.GetFailure().GetCode() != tc.failure {
				t.Fatalf("compact: %v, %v", result, err)
			}
			r := eventReader{t: t, ch: s.Events()}
			ack := r.control(pb.ControlEventKind_CONTROL_EVENT_KIND_DELIVERY_ACK, "").GetControlEvent()
			if ack.GetCommandId() != result.GetCommandId() || ack.GetDeliveryStatus() != tc.status {
				t.Fatalf("unexpected compact acknowledgment: %v", ack)
			}
		})
	}
}

func (s *fakeServer) compact(msg rpcMessage) {
	s.t.Helper()
	var params struct {
		ThreadID     string          `json:"threadId"`
		Instructions json.RawMessage `json:"instructions"`
	}
	if err := json.Unmarshal(msg.Params, &params); err != nil || params.ThreadID != "root" {
		s.t.Fatalf("invalid compact parameters: %s (%v)", msg.Params, err)
	}
	var want string
	if s.scenario == "compact-focused" {
		want = `"keep decisions"`
	}
	if string(params.Instructions) != want {
		s.t.Fatalf("compact instructions: got %s, want %s", params.Instructions, want)
	}
	if s.scenario == "compact-unsupported" {
		s.send(rpcMessage{ID: msg.ID, Error: &rpcError{Code: -32601, Message: "method not found"}})
		return
	}
	s.reply(msg.ID, struct{}{})
}
