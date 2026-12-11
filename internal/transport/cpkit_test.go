package transport_test

import (
	"context"
	"errors"
	"net/http/httptest"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/cpkit"
)

func kitTunnel(t *testing.T, startupErr error) (*cpkit.Kit, *tunnelDriver) {
	t.Helper()
	kit, err := cpkit.New(cpkit.Config{Authorize: func(_ context.Context, machine, header string) bool {
		return machine == "configured-machine" && header == "Bearer test-token"
	}})
	if err != nil {
		t.Fatal(err)
	}
	_, handler := kit.Handler()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	tunnel, _, _, driver := tunnelFixture(t, server.URL)
	driver.openErr = startupErr
	runTunnel(t, tunnel)
	return kit, driver
}

func TestControlPlaneKitWithDaemonPolling(t *testing.T) {
	kit, driver := kitTunnel(t, nil)
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	id, err := kit.StartRun(&pb.RunSpec{RunId: "kit-poll", RuntimeId: driver.ID()}, "")
	if err != nil {
		t.Fatal(err)
	}
	s := receive(t, driver.sessions)
	s.events <- &pb.RecordEnvelope{Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
		Kind:        pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED,
		Interaction: &pb.InteractionRequest{RequestId: "run-approval", Kind: "approval"},
	}}}
	eventually(t, "control-plane interaction projection", func() bool {
		got, err := kit.GetRun(id)
		return err == nil && got.State == pb.RunState_RUN_STATE_WAITING_INTERACTION &&
			len(got.Pending) == 1 && got.Pending[0].GetRequestId() == "run-approval"
	})
	answer, err := kit.AnswerInteraction(ctx, id, "kit-answer", &pb.ActorRef{ActorId: "operator"},
		&pb.AnswerInteractionCommand{RequestId: "run-approval", Approved: true})
	if err != nil || !answer.GetAccepted() || s.answers.Load() != 1 {
		t.Fatalf("answer receipt %v, error %v, driver calls %d", answer, err, s.answers.Load())
	}
	eventually(t, "control-plane return to running", func() bool {
		got, err := kit.GetRun(id)
		return err == nil && got.State == pb.RunState_RUN_STATE_RUNNING && len(got.Pending) == 0
	})
	s.succeed()
	err = kit.WatchRun(ctx, id, cpkit.Callbacks{OnComplete: func(report *pb.CompleteRunRequest) error {
		if report.GetTerminalState() != pb.RunState_RUN_STATE_SUCCEEDED || report.GetNoEventStream() {
			return errors.New("missing completion for the active event stream")
		}
		return nil
	}})
	if err != nil {
		t.Fatal(err)
	}
}

func TestControlPlaneKitCompletesStartupFailure(t *testing.T) {
	kit, driver := kitTunnel(t, &spi.StartupError{Code: pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, Message: "fixture rejection"})
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	id, err := kit.StartRun(&pb.RunSpec{RunId: "kit-startup-failure", RuntimeId: driver.ID()}, "")
	if err != nil {
		t.Fatal(err)
	}
	err = kit.WatchRun(ctx, id, cpkit.Callbacks{OnComplete: func(report *pb.CompleteRunRequest) error {
		if report.GetFailure().GetCode() != pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION || !report.GetNoEventStream() {
			return errors.New("missing startup failure without a stream")
		}
		return nil
	}})
	if err != nil {
		t.Fatal(err)
	}
}
