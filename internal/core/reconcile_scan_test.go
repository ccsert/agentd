package core

import (
	"context"
	"strconv"
	"testing"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

// Generate the overflow case one page at a time. The number of concurrently
// tracked IDs, not total stream length, determines incomplete evidence.
type recoveryPages struct {
	spi.Store
	interaction bool
}

func (p recoveryPages) ListRecordsAfter(_ context.Context, _ string, after uint64, limit int64) ([]*pb.RecordEnvelope, error) {
	const n = recoveryIDLimit + 1
	records := make([]*pb.RecordEnvelope, 0, limit)
	for seq := after + 1; seq <= 2*n+1 && len(records) < int(limit); seq++ {
		id := strconv.FormatUint((seq-1)%n, 10)
		rec := &pb.RecordEnvelope{Seq: seq}
		switch {
		case seq == 2*n+1:
			rec.Payload = &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
				Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_USAGE_REPORTED, Usage: &pb.UsageMetrics{OutputTokens: 42, Complete: true},
			}}
		case p.interaction:
			kind := pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED
			if seq > n {
				kind = pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_RESOLVED
			}
			rec.Payload = &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{Kind: kind, Interaction: &pb.InteractionRequest{RequestId: id}}}
		default:
			kind := pb.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_STARTED
			if seq > n {
				kind = pb.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_COMPLETED
			}
			rec.Payload = &pb.RecordEnvelope_SemanticEvent{SemanticEvent: &pb.SemanticEvent{Kind: kind, ToolCallId: id}}
		}
		records = append(records, rec)
	}
	return records, nil
}

func TestRecoveryTrackingLimitIsConservative(t *testing.T) {
	for _, interaction := range []bool{true, false} {
		k := NewKernel(nil, nil, recoveryPages{interaction: interaction}, nil)
		report, err := k.recoveryReport(t.Context(), spi.RunRecord{NativeSessionHandle: "native"}, spi.RunHybridMeta{}, 2*(recoveryIDLimit+1)+1)
		if err != nil {
			t.Fatal(err)
		}
		h := report.GetRecoveryHandoff()
		if h.GetClassification() != pb.RecoveryClassification_RECOVERY_CLASSIFICATION_SIDE_EFFECTS_UNKNOWN ||
			report.GetUsage().GetOutputTokens() != 42 || report.GetUsage().GetComplete() ||
			report.GetFailure().GetDetails()["open_tool_calls"] != "" {
			t.Fatalf("expected conservative recovery with trailing usage, got %v", report)
		}
	}
}
