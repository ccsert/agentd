package core_test

import (
	"context"
	"path/filepath"
	"testing"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

type interruptSession struct {
	*persistentTurnSession
	targets []string
}

func (s *interruptSession) InterruptTurn(_ context.Context, id string) error {
	s.targets = append(s.targets, id)
	return nil
}

func TestInterruptTurnProtectsNewAndQueuedInputs(t *testing.T) {
	for _, tc := range []struct {
		name   string
		legacy bool
		epoch  int64
	}{
		{"targeted", false, 0}, {"legacy with queue", true, 0}, {"remote", false, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := openRecoveryStore(t, filepath.Join(t.TempDir(), "turn.db"))
			s := &interruptSession{persistentTurnSession: &persistentTurnSession{
				streamID: "stream", events: make(chan *pb.RecordEnvelope, 16), closed: make(chan struct{}),
			}}
			var driver spi.RuntimeSession = s
			if tc.legacy {
				driver = s.persistentTurnSession
			}
			k := newHybridKernel(t, st, nil, &sessionDriver{session: driver})
			run, err := k.StartRun(t.Context(), &pb.RunSpec{RuntimeId: "fake", Prompt: "hello"}, tc.epoch)
			if err != nil {
				t.Fatal(err)
			}
			emit := func(id string, kind pb.ControlEventKind) {
				s.events <- &pb.RecordEnvelope{TurnId: id, Payload: &pb.RecordEnvelope_ControlEvent{
					ControlEvent: &pb.ControlEvent{Kind: kind},
				}}
			}
			begin := func(id string) uint64 {
				emit(id, pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED)
				s.events <- semantic(text, id)
				waitForAssistantText(t, k, run.StreamId, id)
				status, err := k.GetRun(t.Context(), run.RunId)
				if err != nil {
					t.Fatal(err)
				}
				return status.LatestSeq
			}
			check := func(cmd, stream string, cursor uint64, accepted bool) {
				t.Helper()
				res, err := k.InterruptTurn(t.Context(), run.RunId, cmd, stream, cursor)
				if err != nil || res.GetAccepted() != accepted {
					t.Fatalf("%s: %v, %v", cmd, res, err)
				}
			}
			first := begin("first")
			check("old-stream", "stale", first, false)
			check("future", run.StreamId, first+1000, false)
			if _, err := k.InterruptTurn(t.Context(), run.RunId, "empty", run.StreamId, 0); err == nil {
				t.Fatal("missing cursor was accepted")
			}
			if r, err := k.DeliverInput(t.Context(), run.RunId, "queue", nil, &pb.DeliverInputCommand{InputId: "q", Content: "next"}); err != nil || !r.GetAccepted() {
				t.Fatalf("queue: %v, %v", r, err)
			}
			allowed := !tc.legacy && tc.epoch == 0
			check("stop-first", run.StreamId, first, allowed)
			emit("first", pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED)
			begin("second")
			check("stop-first", run.StreamId, first, allowed)
			check("late", run.StreamId, first, false)
			if (allowed && (len(s.targets) != 1 || s.targets[0] != "first")) || (!allowed && len(s.targets) != 0) {
				t.Fatalf("unexpected interruptions %v", s.targets)
			}
		})
	}
}
