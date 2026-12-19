package sqlite_test

import (
	"path/filepath"
	"testing"

	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/store/sqlite"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
)

func TestSaveCommandResultWithTurnModelPreservesPolicyAndSurvivesRestart(t *testing.T) {
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "state.db")
	st, err := sqlite.Open(ctx, dbPath)
	if err != nil {
		t.Fatal(err)
	}
	run := spi.RunRecord{
		RunID:     "run-1",
		SessionID: "sess-1",
		RuntimeID: "fake",
		StreamID:  "stream-1",
		State:     pb.RunState_RUN_STATE_RUNNING,
		InteractionPolicy: &pb.RunInteractionPolicy{
			ApprovalMode:          "ask",
			UserQuestionsMode:     "host",
			UserConfigurationMode: "exclude",
			ServiceTier:           "priority",
		},
	}
	if err := st.CreateEventStream(ctx, run.StreamID, "", run.RunID, run.SessionID); err != nil {
		t.Fatal(err)
	}
	if err := st.UpsertRun(ctx, run); err != nil {
		t.Fatal(err)
	}

	firstModel := &pb.TurnModelOptions{Model: "model-b", ReasoningEffort: "high", ServiceTier: ""}
	firstRes := &pb.CommandResult{
		CommandId:      "cmd-1",
		RunId:          run.RunID,
		Accepted:       true,
		DeliveryStatus: pb.DeliveryStatus_DELIVERY_STATUS_STARTED,
	}
	if err := st.SaveCommandResultWithTurnModel(ctx, firstRes, "cmd-1", run.StreamID, firstModel); err != nil {
		t.Fatal(err)
	}

	// Replaying the same command_id must not overwrite a later turn_model.
	secondModel := &pb.TurnModelOptions{Model: "model-c", ReasoningEffort: "low", ServiceTier: "priority"}
	secondRes := &pb.CommandResult{
		CommandId:      "cmd-2",
		RunId:          run.RunID,
		Accepted:       true,
		DeliveryStatus: pb.DeliveryStatus_DELIVERY_STATUS_STARTED,
	}
	if err := st.SaveCommandResultWithTurnModel(ctx, secondRes, "cmd-2", run.StreamID, secondModel); err != nil {
		t.Fatal(err)
	}
	if err := st.SaveCommandResultWithTurnModel(ctx, firstRes, "cmd-1", run.StreamID, firstModel); err != nil {
		t.Fatal(err)
	}

	// Cross-run command_id collision must be rejected without mutating policy.
	otherRes := &pb.CommandResult{CommandId: "cmd-1", RunId: "run-other", Accepted: true}
	if err := st.SaveCommandResultWithTurnModel(ctx, otherRes, "cmd-1", run.StreamID, firstModel); err == nil {
		t.Fatal("expected cross-run command_id collision error")
	}

	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := sqlite.Open(ctx, dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()

	inspected, err := reopened.InspectRun(ctx, run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	policy := inspected.InteractionPolicy
	if policy.GetApprovalMode() != "ask" ||
		policy.GetUserQuestionsMode() != "host" ||
		policy.GetUserConfigurationMode() != "exclude" ||
		policy.GetServiceTier() != "priority" {
		t.Fatalf("non-model interaction policy fields changed: %v", policy)
	}
	if !proto.Equal(policy.GetTurnModel(), secondModel) {
		t.Fatalf("turn_model = %v, want %v", policy.GetTurnModel(), secondModel)
	}

	gotRes, found, err := reopened.GetCommandResult(ctx, "cmd-2")
	if err != nil || !found || !gotRes.GetAccepted() {
		t.Fatalf("GetCommandResult(cmd-2) = (%v, %v, %v)", gotRes, found, err)
	}

	// Missing run or mismatched stream must fail with ErrRunNotFound and leave no receipt.
	missingRes := &pb.CommandResult{CommandId: "cmd-miss", RunId: run.RunID, Accepted: true}
	if err := reopened.SaveCommandResultWithTurnModel(ctx, missingRes, "cmd-miss", "wrong-stream", secondModel); err != spi.ErrRunNotFound {
		t.Fatalf("mismatched stream err = %v, want ErrRunNotFound", err)
	}
	if _, found, err := reopened.GetCommandResult(ctx, "cmd-miss"); err != nil || found {
		t.Fatalf("receipt committed for mismatched stream: found=%v err=%v", found, err)
	}

	// Terminal FinishRun with nil InteractionPolicy on the same stream must preserve turn_model.
	finished := run
	finished.State = pb.RunState_RUN_STATE_SUCCEEDED
	finished.InteractionPolicy = nil
	if err := reopened.FinishRun(ctx, finished, &pb.RecordEnvelope{RunId: run.RunID, SessionId: run.SessionID, StreamId: run.StreamID, Seq: 1}, nil, false); err != nil {
		t.Fatal(err)
	}
	afterFinish, err := reopened.InspectRun(ctx, run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(afterFinish.InteractionPolicy.GetTurnModel(), secondModel) {
		t.Fatalf("after FinishRun turn_model = %v, want %v", afterFinish.InteractionPolicy.GetTurnModel(), secondModel)
	}
}
