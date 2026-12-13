package core_test

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
)

func TestDriverExitPrecedesSingleDurableTerminal(t *testing.T) {
	st := openRecoveryStore(t, filepath.Join(t.TempDir(), "state.db"))
	exit := &pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL,
		RunState: pb.RunState_RUN_STATE_FAILED, Usage: &pb.UsageMetrics{OutputTokens: 7},
		Failure: &pb.FailureDetail{Message: "driver failed"}}
	closed := &pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_SESSION_CLOSED}
	ctrl := func(c *pb.ControlEvent) *pb.RecordEnvelope {
		return &pb.RecordEnvelope{Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: c}}
	}
	k, run, _ := startStreamTestRun(t, st, ctrl(exit), ctrl(closed))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var live []*pb.RecordEnvelope
	if err := k.Subscribe(ctx, run.GetStreamId(), 0, true, func(r *pb.RecordEnvelope) error {
		live = append(live, r)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	stored, err := st.ListRecordsAfter(ctx, run.GetStreamId(), 0, 10)
	if err != nil || len(stored) != 3 || len(live) != 3 {
		t.Fatalf("stored=%d live=%d err=%v", len(stored), len(live), err)
	}
	for i, kind := range []pb.ControlEventKind{pb.ControlEventKind_CONTROL_EVENT_KIND_RUNTIME_ENDED,
		pb.ControlEventKind_CONTROL_EVENT_KIND_SESSION_CLOSED, pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL} {
		if stored[i].GetControlEvent().GetKind() != kind || !proto.Equal(stored[i], live[i]) || stored[i].GetSeq() != uint64(i+1) {
			t.Fatalf("record %d: want %s, got %s", i, kind, stored[i].GetControlEvent().GetKind())
		}
	}
	if exit.GetKind() != pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL {
		t.Fatal("mutated driver input")
	}
	for _, i := range []int{0, 2} {
		c := stored[i].GetControlEvent()
		if c.GetRunState() != exit.GetRunState() || c.GetFailure().GetMessage() != exit.GetFailure().GetMessage() || c.GetUsage().GetOutputTokens() != 7 {
			t.Fatalf("lost runtime outcome at %d: %v", i, c)
		}
	}
}

func TestChildExitDoesNotCompleteParent(t *testing.T) {
	st := openRecoveryStore(t, filepath.Join(t.TempDir(), "state.db"))
	child := &pb.RecordEnvelope{AgentPath: []string{"child"}, Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
		Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL, RunState: pb.RunState_RUN_STATE_FAILED,
	}}}
	k, run, session := startStreamTestRun(t, st, child)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := k.Subscribe(ctx, run.GetStreamId(), 0, true, func(r *pb.RecordEnvelope) error {
		if r.GetSeq() == 1 && r.GetControlEvent().GetKind() == pb.ControlEventKind_CONTROL_EVENT_KIND_RUNTIME_ENDED {
			session.events <- batchDelta("parent finished")
			session.events <- &pb.RecordEnvelope{Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
				Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL, RunState: pb.RunState_RUN_STATE_SUCCEEDED,
			}}}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	records, err := st.ListRecordsAfter(ctx, run.GetStreamId(), 0, 10)
	if err != nil || len(records) != 4 || records[1].GetSemanticEvent().GetText() != "parent finished" ||
		records[3].GetControlEvent().GetRunState() != pb.RunState_RUN_STATE_SUCCEEDED {
		t.Fatalf("premature termination after child exit, records=%d err=%v", len(records), err)
	}
}

func TestLegacyTerminalAtReplayPageBoundary(t *testing.T) {
	ctx := t.Context()
	st := openRecoveryStore(t, filepath.Join(t.TempDir(), "state.db"))
	k := openRecoveryKernel(t, st, nil)
	run := spi.RunRecord{RunID: "legacy", SessionID: "session", StreamID: "history"}
	if err := st.CreateEventStream(ctx, run.StreamID, "", run.RunID, run.SessionID); err != nil {
		t.Fatal(err)
	}
	records := make([]*pb.RecordEnvelope, 202)
	for i := range records {
		records[i] = recoveryRecord(run, uint64(i+1))
	}
	for _, i := range []int{199, 201} {
		records[i].Payload = &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
			Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL, RunState: pb.RunState_RUN_STATE_SUCCEEDED}}
	}
	for _, r := range records {
		if err := st.AppendRecord(ctx, r); err != nil {
			t.Fatal(err)
		}
	}
	for _, cursor := range []uint64{0, 199, 200, 202} {
		last := cursor
		err := k.Subscribe(ctx, run.StreamID, cursor, false, func(r *pb.RecordEnvelope) error {
			last++
			expected := proto.CloneOf(records[last-1])
			if last == 200 {
				expected.GetControlEvent().Kind = pb.ControlEventKind_CONTROL_EVENT_KIND_RUNTIME_ENDED
			}
			if !proto.Equal(r, expected) {
				t.Fatalf("cursor %d record %d kind=%s", cursor, last, r.GetControlEvent().GetKind())
			}
			return nil
		})
		if err != nil || last != 202 {
			t.Fatalf("cursor %d stopped at %d: %v", cursor, last, err)
		}
	}
	raw, err := st.ListRecordsAfter(ctx, run.StreamID, 199, 1)
	if err != nil || len(raw) != 1 || !proto.Equal(raw[0], records[199]) {
		t.Fatalf("historical WAL was changed: %v", err)
	}
}
