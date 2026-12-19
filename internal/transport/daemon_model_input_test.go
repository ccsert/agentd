package transport_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/store/sqlite"
	"agentd.dev/agentd/internal/transport"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type modelInputTestDriver struct {
	session     *modelInputTestSession
	scopedToken string
}

func (d *modelInputTestDriver) ID() string { return "fake" }
func (d *modelInputTestDriver) Family() pb.ProtocolFamily {
	return pb.ProtocolFamily_PROTOCOL_FAMILY_ACP
}
func (d *modelInputTestDriver) Source() string { return "builtin" }
func (d *modelInputTestDriver) Probe(context.Context, pb.ProbeLevel) (*pb.RuntimeDescriptor, error) {
	return &pb.RuntimeDescriptor{
		RuntimeId:    "fake",
		Installed:    true,
		Capabilities: &pb.RuntimeCapabilities{SupportsPriority: true},
	}, nil
}
func (d *modelInputTestDriver) OpenSession(_ context.Context, req spi.OpenRequest) (spi.RuntimeSession, error) {
	if token := req.Spec.GetRunCredentials()["AGENTD_RUN_TOKEN"]; token != "" {
		d.scopedToken = token
	}
	return d.session, nil
}

type modelInputTestSession struct {
	events chan *pb.RecordEnvelope
	got    *pb.TurnModelOptions
}

func (s *modelInputTestSession) StreamID() string            { return "stream-model-rpc" }
func (s *modelInputTestSession) NativeSessionHandle() string { return "native-model-rpc" }
func (s *modelInputTestSession) EffectiveCapabilities() *pb.RuntimeCapabilities {
	return &pb.RuntimeCapabilities{SupportsPriority: true}
}
func (s *modelInputTestSession) Events() <-chan *pb.RecordEnvelope { return s.events }
func (s *modelInputTestSession) Deliver(_ context.Context, id string, _ *pb.ActorRef, _ *pb.DeliverInputCommand) (*pb.CommandResult, error) {
	return &pb.CommandResult{CommandId: id, Accepted: true, DeliveryStatus: pb.DeliveryStatus_DELIVERY_STATUS_STARTED}, nil
}
func (s *modelInputTestSession) DeliverModelInput(_ context.Context, id string, _ *pb.ActorRef, _ *pb.DeliverInputCommand, tm *pb.TurnModelOptions) (*pb.CommandResult, error) {
	s.got = proto.CloneOf(tm)
	return &pb.CommandResult{
		CommandId:      id,
		Accepted:       true,
		DeliveryStatus: pb.DeliveryStatus_DELIVERY_STATUS_STARTED,
		ProcessedAt:    timestamppb.Now(),
	}, nil
}
func (s *modelInputTestSession) Abort(context.Context, string) error { return nil }
func (s *modelInputTestSession) Withdraw(context.Context, string) error {
	return nil
}
func (s *modelInputTestSession) AnswerInteraction(context.Context, *pb.AnswerInteractionCommand) error {
	return nil
}
func (s *modelInputTestSession) Close(context.Context, bool) pb.CleanupState {
	return pb.CleanupState_CLEANUP_STATE_CONFIRMED
}

func TestDaemonDeliverModelInputRPCAndScopeGuard(t *testing.T) {
	ctx := t.Context()
	st, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	sess := &modelInputTestSession{events: make(chan *pb.RecordEnvelope, 8)}
	drv := &modelInputTestDriver{session: sess}
	rt := spi.NewRuntimeRegistry()
	rt.MustRegister(drv)
	k := core.NewKernel(rt, nil, st, nil)
	t.Cleanup(func() { _ = k.Shutdown(context.Background()) })

	srv := transport.NewDaemonServer(config.Config{}, "machine-1", k).WithLocalAuthToken("operator-token")
	httpSrv := httptest.NewServer(srv.Handler())
	defer httpSrv.Close()
	client := agentdv1connect.NewDaemonServiceClient(http.DefaultClient, httpSrv.URL)

	start, err := client.StartRun(ctx, bearerRequest(&pb.StartRunRequest{
		Spec: &pb.RunSpec{
			RunId:           "rpc-run",
			RuntimeId:       "fake",
			Model:           "model-a",
			ApprovalMode:    "ask",
			WorkspaceGroup:  "group",
			AgentVisibility: pb.AgentVisibility_AGENT_VISIBILITY_SIBLINGS_COLLABORATE,
		},
	}, "operator-token"))
	if err != nil || start.Msg.GetRunId() != "rpc-run" {
		t.Fatalf("StartRun = (%v, %v)", start, err)
	}

	// Invalid request returns InvalidArgument.
	_, err = client.DeliverModelInput(ctx, bearerRequest(&pb.DeliverModelInputRequest{
		RunId:     "rpc-run",
		CommandId: "bad-mode",
		Input:     &pb.DeliverInputCommand{InputId: "i0", Content: "hi", Mode: pb.DeliveryMode_DELIVERY_MODE_NOW},
		TurnModel: &pb.TurnModelOptions{Model: "model-b"},
	}, "operator-token"))
	var cerr *connect.Error
	if !errors.As(err, &cerr) || cerr.Code() != connect.CodeInvalidArgument {
		t.Fatalf("bad mode err = %v, want InvalidArgument", err)
	}

	// Scoped run token must be denied.
	if drv.scopedToken == "" {
		t.Fatal("expected scoped run token to be issued")
	}
	_, err = client.DeliverModelInput(ctx, bearerRequest(&pb.DeliverModelInputRequest{
		RunId:     "rpc-run",
		CommandId: "scoped",
		Input:     &pb.DeliverInputCommand{InputId: "i1", Content: "hi", Mode: pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE},
		TurnModel: &pb.TurnModelOptions{Model: "model-b"},
	}, drv.scopedToken))
	if !errors.As(err, &cerr) || cerr.Code() != connect.CodePermissionDenied {
		t.Fatalf("scoped token err = %v, want PermissionDenied", err)
	}

	_, err = client.InterruptTurn(ctx, bearerRequest(&pb.InterruptTurnRequest{
		RunId: "rpc-run", StreamId: sess.StreamID(), AfterSeq: 1, CommandId: "scoped-interrupt",
	}, drv.scopedToken))
	if connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("scoped interrupt err = %v, want PermissionDenied", err)
	}

	_, err = client.PrepareRuntime(ctx, bearerRequest(&pb.PrepareRuntimeRequest{RuntimeId: "test"}, drv.scopedToken))
	if connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("scoped preparation err = %v, want PermissionDenied", err)
	}

	// Valid operator call succeeds and updates InteractionPolicy.turn_model.
	wantModel := &pb.TurnModelOptions{Model: "model-b", ReasoningEffort: "high", ServiceTier: "priority"}
	resp, err := client.DeliverModelInput(ctx, bearerRequest(&pb.DeliverModelInputRequest{
		RunId:     "rpc-run",
		CommandId: "cmd-1",
		Input:     &pb.DeliverInputCommand{InputId: "i1", Content: "switch now", Mode: pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE},
		TurnModel: wantModel,
	}, "operator-token"))
	if err != nil || !resp.Msg.GetResult().GetAccepted() {
		t.Fatalf("DeliverModelInput = (%v, %v)", resp, err)
	}
	if !proto.Equal(sess.got, wantModel) {
		t.Fatalf("driver received turn_model = %v, want %v", sess.got, wantModel)
	}
	got, err := client.GetRun(ctx, bearerRequest(&pb.GetRunRequest{RunId: "rpc-run"}, "operator-token"))
	if err != nil {
		t.Fatal(err)
	}
	if got.Msg.GetModel() != "model-a" {
		t.Fatalf("GetRun.Model = %q, want model-a", got.Msg.GetModel())
	}
	if got.Msg.GetInteractionPolicy().GetApprovalMode() != "ask" || !proto.Equal(got.Msg.GetInteractionPolicy().GetTurnModel(), wantModel) {
		t.Fatalf("GetRun.InteractionPolicy = %v", got.Msg.GetInteractionPolicy())
	}
}
