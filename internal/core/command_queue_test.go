package core_test

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/store/sqlite"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
)

type queuedCommandSession struct {
	*fakeSession
	entered chan struct{}
	release chan struct{}
}

func (s *queuedCommandSession) block(ctx context.Context) error {
	close(s.entered)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-s.release:
		return nil
	}
}

func (s *queuedCommandSession) Deliver(ctx context.Context, id string, sender *pb.ActorRef, cmd *pb.DeliverInputCommand) (*pb.CommandResult, error) {
	if id != "blocked" {
		return s.fakeSession.Deliver(ctx, id, sender, cmd)
	}
	if err := s.block(ctx); err != nil {
		return nil, err
	}
	return &pb.CommandResult{Accepted: true, DeliveryStatus: pb.DeliveryStatus_DELIVERY_STATUS_QUEUED_LOCAL_WAL}, nil
}

func (s *queuedCommandSession) AnswerInteraction(ctx context.Context, _ *pb.AnswerInteractionCommand) error {
	return s.block(ctx)
}

type queuedResult struct {
	res *pb.CommandResult
	err error
}

func blockedCommand(t *testing.T, approval bool, spec *pb.RunSpec) (*core.Kernel, *sqlite.Store, *pb.StartRunResponse, *queuedCommandSession, <-chan queuedResult) {
	t.Helper()
	st := openRecoveryStore(t, filepath.Join(t.TempDir(), "commands.db"))
	s := &queuedCommandSession{
		fakeSession: &fakeSession{events: make(chan *pb.RecordEnvelope, 16), deliverCalls: &atomic.Int32{}},
		entered:     make(chan struct{}), release: make(chan struct{}),
	}
	k := newHybridKernel(t, st, nil, &sessionDriver{session: s})
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	spec.RunId, spec.RuntimeId = "run", "fake"
	run, err := k.StartRun(ctx, spec, 7)
	if err != nil {
		t.Fatal(err)
	}
	if approval {
		s.events <- interactionRecord(requested, &pb.InteractionRequest{RequestId: "approval", Kind: "approval"})
		waitWaveRecord(t, k, run, func(r *pb.RecordEnvelope) bool { return r.GetControlEvent().GetKind() == requested })
	}
	result := make(chan queuedResult, 1)
	go func() {
		var r queuedResult
		if approval {
			r.res, r.err = k.AnswerInteraction(ctx, run.RunId, "blocked", nil, &pb.AnswerInteractionCommand{RequestId: "approval", Approved: true})
		} else {
			r.res, r.err = k.DeliverInput(ctx, run.RunId, "blocked", nil, &pb.DeliverInputCommand{InputId: "later", Content: "followup", Mode: pb.DeliveryMode_DELIVERY_MODE_AFTER_TURN})
		}
		result <- r
	}()
	select {
	case <-s.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("driver did not receive first command")
	}
	return k, st, run, s, result
}

func TestRunCancellationInterruptsInFlightCommand(t *testing.T) {
	for _, approval := range []bool{false, true} {
		t.Run(fmt.Sprintf("approval=%t", approval), func(t *testing.T) {
			k, st, run, s, first := blockedCommand(t, approval, &pb.RunSpec{})
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			stop := make(chan queuedResult, 1)
			go func() {
				if approval {
					cmd := &pb.CommandEnvelope{RunId: run.RunId, CommandId: "stop",
						Command: &pb.CommandEnvelope_CancelRun{CancelRun: &pb.CancelRunCommand{ForceKill: true}}}
					res, err := k.ExecuteCommandWithDelivery(ctx, cmd, &core.CommandDelivery{Target: "control", LeaseEpoch: 7})
					stop <- queuedResult{res, err}
					return
				}
				res, err := k.CancelRun(ctx, run.RunId, "stop", "operator stopped", true)
				stop <- queuedResult{res, err}
			}()
			var r queuedResult
			select {
			case r = <-stop:
			case <-ctx.Done():
				close(s.release)
				<-stop
				t.Fatal("CancelRun waited behind the command it needed to interrupt")
			}
			if r.err != nil || !r.res.GetAccepted() {
				t.Fatalf("stop receipt %v, %v", r.res, r.err)
			}
			if approval {
				target, ack, found, err := st.GetCommandAck(t.Context(), spi.CommandReceiptKey("stop"))
				if err != nil || !found || target != "control" || ack.LeaseEpoch != 7 || !proto.Equal(ack.Result, r.res) {
					t.Fatalf("missing stop acknowledgment: target=%q ack=%v found=%t err=%v", target, ack, found, err)
				}
			}
			f := <-first
			if f.res.GetAccepted() || (approval && f.res.GetFailure() == nil) || (!approval && !errors.Is(f.err, context.Canceled)) {
				t.Fatalf("blocked command was not interrupted: %v, %v", f.res, f.err)
			}
			replay, err := k.CancelRun(t.Context(), run.RunId, "stop", "retry", false)
			if err != nil || !proto.Equal(r.res, replay) || !s.forced.Load() || s.closeCalls.Load() != 1 {
				t.Fatalf("unstable stop receipt %v, %v", replay, err)
			}
			status, err := k.GetRun(t.Context(), run.RunId)
			if err != nil || status.GetState() != pb.RunState_RUN_STATE_CANCELLED || len(status.GetPendingInteractions()) != 0 ||
				status.GetCleanupState() != pb.CleanupState_CLEANUP_STATE_CONFIRMED || k.ActiveRunCount() != 0 {
				t.Fatalf("unexpected run state %v, %v", status, err)
			}
			outbox, err := st.ListPendingTerminals(t.Context(), 4)
			if err != nil || len(outbox) != 1 || outbox[0].GetTerminalState() != status.GetState() || outbox[0].GetLeaseEpoch() != 7 {
				t.Fatalf("unexpected terminal outbox %v, %v", outbox, err)
			}
			records, err := st.ListRecordsAfter(t.Context(), run.StreamId, 0, 32)
			if err != nil || len(records) < 1 || records[len(records)-1].GetControlEvent().GetKind() != pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL {
				t.Fatalf("missing terminal: %v, %v", records, err)
			}
			for _, rec := range records[:len(records)-1] {
				if rec.GetSemanticEvent().GetKind() == input || rec.GetControlEvent().GetKind() != requested {
					t.Fatalf("unexpected record after cancellation: %v", rec)
				}
			}
		})
	}
}

func TestQueuedInputHonorsCallerDeadline(t *testing.T) {
	k, st, run, s, first := blockedCommand(t, false, &pb.RunSpec{})
	var wg sync.WaitGroup
	for i := range 16 {
		wg.Go(func() {
			ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
			defer cancel()
			res, err := k.DeliverInput(ctx, run.RunId, fmt.Sprintf("queued-%d", i), nil, &pb.DeliverInputCommand{Content: "stale"})
			if !errors.Is(err, context.DeadlineExceeded) || res != nil {
				t.Errorf("expired command returned %v, %v", res, err)
			}
		})
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Error("expired callers still waiting behind first command")
	}
	close(s.release)
	<-done
	if r := <-first; r.err != nil || !r.res.GetAccepted() {
		t.Fatalf("first receipt %v, %v", r.res, r.err)
	}
	if calls := s.deliverCalls.Load(); calls != 0 {
		t.Fatalf("driver received %d expired commands", calls)
	}
	if _, found, err := st.GetCommandResult(t.Context(), "queued-0"); err != nil || found {
		t.Fatalf("undispatched command left a receipt: found=%t err=%v", found, err)
	}
}

func TestCloseAfterTurnWithEventsBeforeDeliveryReceipt(t *testing.T) {
	t.Run("early turn", func(t *testing.T) { verifyEarlyTurnEvents(t, true, false) })
	t.Run("withdraw queued input", func(t *testing.T) { verifyEarlyTurnEvents(t, true, true) })
	t.Run("no initial prompt", func(t *testing.T) { verifyEarlyTurnEvents(t, false, false) })
}

func verifyEarlyTurnEvents(t *testing.T, initial, withdraw bool) {
	t.Helper()
	spec := &pb.RunSpec{CloseAfterTurn: true}
	var turns []string
	if initial {
		spec.Prompt, spec.InputId = "opening", "initial"
		turns = append(turns, "initial")
	}
	k, st, run, s, result := blockedCommand(t, false, spec)
	if !withdraw {
		turns = append(turns, "later")
	}
	for _, id := range turns {
		for _, kind := range []pb.ControlEventKind{pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED, pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED} {
			e := &pb.ControlEvent{Kind: kind, InputId: id, RunState: pb.RunState_RUN_STATE_SUCCEEDED}
			s.events <- &pb.RecordEnvelope{TurnId: id, Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: e}}
		}
	}
	// This record is persisted only after the pump has applied the end events.
	s.events <- semantic(text, "drained")
	waitWaveRecord(t, k, run, func(r *pb.RecordEnvelope) bool { return r.GetSemanticEvent().GetText() == "drained" })
	close(s.release)
	if r := <-result; r.err != nil || !r.res.GetAccepted() {
		t.Fatalf("delivery receipt %v, %v", r.res, r.err)
	}
	if withdraw {
		if r, err := k.WithdrawInput(t.Context(), run.RunId, "withdraw", "later"); err != nil || !r.GetAccepted() {
			t.Fatalf("withdraw receipt %v, %v", r, err)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := k.Subscribe(ctx, run.StreamId, 0, true, func(*pb.RecordEnvelope) error { return nil }); err != nil {
		t.Fatalf("all turns ended but session was not closed: %v", err)
	}
	status, err := k.GetRun(t.Context(), run.RunId)
	if err != nil || status.GetState() != pb.RunState_RUN_STATE_SUCCEEDED || s.closeCalls.Load() != 1 {
		t.Fatalf("unexpected final state %v, %v", status, err)
	}
	records, err := st.ListRecordsAfter(t.Context(), run.StreamId, 0, 32)
	var inputs int
	for _, rec := range records {
		if e := rec.GetSemanticEvent(); e.GetKind() == input && e.GetAttributes()["input_id"] == "later" {
			inputs++
		}
	}
	if err != nil || inputs != 1 {
		t.Fatalf("want a single accepted input, got %d: %v", inputs, err)
	}
}

func TestQueuedInputVisibleWhileDriverWaitsForApproval(t *testing.T) {
	k, st, run, s, result := blockedCommand(t, false, &pb.RunSpec{})
	s.events <- interactionRecord(requested, &pb.InteractionRequest{RequestId: "review", Kind: "approval"})
	waitWaveRecord(t, k, run, func(r *pb.RecordEnvelope) bool { return r.GetControlEvent().GetKind() == requested })
	close(s.release)
	if r := <-result; r.err != nil || r.res.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_QUEUED_LOCAL_WAL {
		t.Fatalf("delivery receipt %v, %v", r.res, r.err)
	}
	// There may be no more driver output until a user answers.
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	observed := errors.New("queued input recorded")
	err := k.Subscribe(ctx, run.StreamId, 0, true, func(rec *pb.RecordEnvelope) error {
		if e := rec.GetSemanticEvent(); e.GetKind() == input && e.GetAttributes()["input_id"] == "later" {
			return observed
		}
		return nil
	})
	if !errors.Is(err, observed) {
		t.Fatalf("accepted follow-up missing from live WAL: %v", err)
	}
	status, err := k.GetRun(t.Context(), run.RunId)
	if err != nil || status.GetState() != pb.RunState_RUN_STATE_WAITING_INTERACTION || len(status.GetPendingInteractions()) != 1 {
		t.Fatalf("input changed pending request %v, %v", status, err)
	}
	s.events <- semantic(input, "followup")
	if r, err := k.CancelRun(t.Context(), run.RunId, "cancel", "test", false); err != nil || !r.GetAccepted() {
		t.Fatalf("stop receipt %v, %v", r, err)
	}
	records, err := st.ListRecordsAfter(t.Context(), run.StreamId, 0, 32)
	if err != nil || len(records) != 3 || records[0].GetControlEvent().GetKind() != requested ||
		records[1].GetSemanticEvent().GetKind() != input || records[2].GetControlEvent().GetKind() != pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL {
		t.Fatalf("unexpected replay after late echo and cancellation: %v, %v", records, err)
	}
}

func TestRemoteCancellationCannotStopPrivateRun(t *testing.T) {
	k, _, s := openTestRun(t, 0)
	cmd := &pb.CommandEnvelope{RunId: "run", CommandId: "untrusted",
		Command: &pb.CommandEnvelope_CancelRun{CancelRun: &pb.CancelRunCommand{ForceKill: true}}}
	res, err := k.ExecuteCommand(t.Context(), cmd)
	if err != nil || res.GetAccepted() || res.GetFailure().GetCode() != pb.FailureCode_FAILURE_CODE_COLLABORATION_DISABLED {
		t.Fatalf("remote cancellation of a private run: %v, %v", res, err)
	}
	if delivered, err := k.DeliverInput(t.Context(), "run", "followup", nil, &pb.DeliverInputCommand{Content: "still active"}); err != nil ||
		!delivered.GetAccepted() || s.closeCalls.Load() != 0 {
		t.Fatalf("private session was interrupted: %v, %v", delivered, err)
	}
}

func TestCloseRunWaitsForInFlightCommands(t *testing.T) {
	for _, approval := range []bool{true, false} {
		t.Run(fmt.Sprintf("approval=%t", approval), func(t *testing.T) {
			k, st, run, s, first := blockedCommand(t, approval, &pb.RunSpec{})
			ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
			defer cancel()
			if r, err := k.CloseRun(ctx, run.RunId, "close", "finish"); !errors.Is(err, context.DeadlineExceeded) || r != nil {
				t.Fatalf("normal close preempted an in-flight command: %v, %v", r, err)
			}
			if _, found, err := st.GetCommandResult(t.Context(), "close"); err != nil || found {
				t.Fatalf("undispatched close receipt: found=%t, err=%v", found, err)
			}
			close(s.release)
			if r := <-first; r.err != nil || !r.res.GetAccepted() {
				t.Fatalf("interrupted command: %v, %v", r.res, r.err)
			}
			waitWaveRecord(t, k, run, func(r *pb.RecordEnvelope) bool {
				if approval {
					return r.GetControlEvent().GetKind() == resolved && r.GetControlEvent().GetCommandId() == "blocked"
				}
				return r.GetSemanticEvent().GetAttributes()["input_id"] == "later"
			})
			if !approval {
				s.events <- &pb.RecordEnvelope{Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
					Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED,
				}}}
			}
			s.events <- &pb.RecordEnvelope{Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
				Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, RunState: pb.RunState_RUN_STATE_SUCCEEDED,
			}}}
			waitWaveRecord(t, k, run, func(r *pb.RecordEnvelope) bool {
				return r.GetControlEvent().GetKind() == pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED
			})
			if r, err := k.CloseRun(t.Context(), run.RunId, "close", "finish"); err != nil || !r.GetAccepted() {
				t.Fatalf("normal close retry: %v, %v", r, err)
			}
			status, err := k.GetRun(t.Context(), run.RunId)
			if err != nil || status.GetState() != pb.RunState_RUN_STATE_SUCCEEDED || s.forced.Load() {
				t.Fatalf("normal close changed turn outcome: %v, %v", status, err)
			}
		})
	}
}

type abortReportingSession struct {
	*persistentTurnSession
	dropped int
	err     error
}

func (s *abortReportingSession) AbortWithQueueReport(context.Context, string) (int, error) {
	return s.dropped, s.err
}

func TestAbortRetiresOnlyReportedQueuedTurns(t *testing.T) {
	for _, tc := range []struct {
		name    string
		report  bool
		dropped int
		err     error
	}{
		{name: "all removed", report: true, dropped: 2},
		{name: "removed before interrupt error", report: true, dropped: 2, err: errors.New("interrupt failed")},
		{name: "partially removed", report: true, dropped: 1},
		{name: "no queue report"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := openRecoveryStore(t, filepath.Join(t.TempDir(), "abort.db"))
			s := &persistentTurnSession{streamID: "queue", events: make(chan *pb.RecordEnvelope, 16), closed: make(chan struct{})}
			var session spi.RuntimeSession = s
			if tc.report {
				session = &abortReportingSession{persistentTurnSession: s, dropped: tc.dropped, err: tc.err}
			}
			k := newHybridKernel(t, st, nil, &sessionDriver{session: session})
			run, err := k.StartRun(t.Context(), &pb.RunSpec{RuntimeId: "fake", Prompt: "start", CloseAfterTurn: true}, 1)
			if err != nil {
				t.Fatal(err)
			}
			turn := func() {
				for _, kind := range []pb.ControlEventKind{pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED, pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED} {
					s.events <- &pb.RecordEnvelope{Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{Kind: kind, RunState: pb.RunState_RUN_STATE_SUCCEEDED}}}
				}
			}
			for _, id := range []string{"one", "two"} {
				if r, err := k.DeliverInput(t.Context(), run.RunId, id, nil, &pb.DeliverInputCommand{InputId: id, Content: id}); err != nil || !r.GetAccepted() {
					t.Fatalf("queue input %s: %v, %v", id, r, err)
				}
			}
			turn()
			s.events <- semantic(text, "initial ended")
			waitForAssistantText(t, k, run.StreamId, "initial ended")
			if r, err := k.AbortRun(t.Context(), run.RunId, "abort", "stop turn"); err != nil || r.GetAccepted() != (tc.err == nil) {
				t.Fatalf("abort result: %v, %v", r, err)
			}
			for range 2 - tc.dropped {
				select {
				case <-s.closed:
					t.Fatal("closed before draining retained inputs")
				case <-time.After(50 * time.Millisecond):
				}
				turn()
			}
			select {
			case <-s.closed:
			case <-time.After(time.Second):
				t.Fatal("idle run still waiting for removed turns")
			}
			if state := waitWaveTerminal(t, k, run); state.GetState() != pb.RunState_RUN_STATE_SUCCEEDED {
				t.Fatalf("unexpected terminal: %v", state)
			}
		})
	}
}
