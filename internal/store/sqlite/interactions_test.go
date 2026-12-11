package sqlite_test

import (
	"path/filepath"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/store/sqlite"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestInteractionProjectionFencesStreamsAndPreservesTerminalState(t *testing.T) {
	const (
		requested = pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED
		resolved  = pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_RESOLVED
		running   = pb.RunState_RUN_STATE_RUNNING
		waiting   = pb.RunState_RUN_STATE_WAITING_INTERACTION
		failed    = pb.RunState_RUN_STATE_FAILED
	)
	ctx := t.Context()
	st, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	run := spi.RunRecord{RunID: "run", SessionID: "session", StreamID: "current", State: running,
		InteractionPolicy: &pb.RunInteractionPolicy{ApprovalMode: "auto_safe", UserQuestionsMode: "host"}}
	for _, stream := range []string{"old", run.StreamID} {
		if err := st.CreateEventStream(ctx, stream, "", run.RunID, run.SessionID); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.UpsertRun(ctx, run); err != nil {
		t.Fatal(err)
	}
	also := &pb.InteractionRequest{RequestId: "also", Kind: "approval", Prompt: "private tool prompt",
		TimeoutSeconds: 3, ExpiresAt: timestamppb.New(time.Now().Add(3 * time.Second))}
	appendRecord := func(stream string, seq uint64, kind pb.ControlEventKind, q *pb.InteractionRequest) {
		t.Helper()
		err := st.AppendRecord(ctx, &pb.RecordEnvelope{RunId: run.RunID, SessionId: run.SessionID, StreamId: stream, Seq: seq,
			Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{Kind: kind, Interaction: q}}})
		if err != nil {
			t.Fatal(err)
		}
	}
	inspect := func(want pb.RunState, count int) spi.RunInspection {
		t.Helper()
		got, err := st.InspectRun(ctx, run.RunID)
		if err != nil || got.State != want || len(got.PendingInteractions) != count {
			t.Fatalf("inspection %+v, %v; want %s, pending %d", got, err, want, count)
		}
		if got.InteractionPolicy.GetApprovalMode() != "auto_safe" {
			t.Fatalf("policy = %v", got.InteractionPolicy)
		}
		return got
	}

	first := &pb.InteractionRequest{RequestId: "first", Kind: "question"}
	appendRecord("old", 1, requested, first)
	inspect(running, 0)
	appendRecord("current", 1, requested, first)
	appendRecord("current", 2, requested, also)
	appendRecord("current", 3, requested, first)
	appendRecord("old", 2, resolved, first)
	appendRecord("current", 4, resolved, &pb.InteractionRequest{RequestId: "unknown"})
	inspect(waiting, 2)
	appendRecord("current", 5, resolved, first)
	req := inspect(waiting, 1).PendingInteractions[0]
	if req.GetRequestId() != "also" || req.GetPrompt() != "" || !req.GetExpiresAt().IsValid() {
		t.Fatalf("diagnostic interaction summary = %v", req)
	}
	appendRecord("current", 6, resolved, also)
	appendRecord("current", 2, requested, also) // Exact WAL retry.
	inspect(running, 0)
	appendRecord("current", 7, requested, first)
	run.State, run.InteractionPolicy = failed, nil
	if err := st.FinishRun(ctx, run, &pb.RecordEnvelope{RunId: "run", SessionId: "session", StreamId: "current", Seq: 8}, nil, false); err != nil {
		t.Fatal(err)
	}
	appendRecord("current", 9, requested, also)
	appendRecord("current", 10, resolved, first)
	inspect(failed, 0)
}
