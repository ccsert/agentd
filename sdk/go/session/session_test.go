package session_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"agentd.dev/agentd/sdk/go/session"
	"connectrpc.com/connect"
)

type fakeDaemon struct {
	agentdv1connect.UnimplementedDaemonServiceHandler
	mu    sync.Mutex
	specs []*pb.RunSpec
	auth  []string
}

func (d *fakeDaemon) StartRun(_ context.Context, req *connect.Request[pb.StartRunRequest]) (*connect.Response[pb.StartRunResponse], error) {
	d.mu.Lock()
	d.specs = append(d.specs, req.Msg.GetSpec())
	d.auth = append(d.auth, req.Header().Get("Authorization"))
	d.mu.Unlock()
	spec := req.Msg.GetSpec()
	return connect.NewResponse(&pb.StartRunResponse{
		RunId:     spec.GetRunId(),
		SessionId: spec.GetSessionId(),
		StreamId:  "stream-" + spec.GetRunId(),
		State:     pb.RunState_RUN_STATE_RUNNING,
	}), nil
}

func (d *fakeDaemon) SubscribeEvents(_ context.Context, req *connect.Request[pb.SubscribeEventsRequest], stream *connect.ServerStream[pb.SubscribeEventsResponse]) error {
	if !req.Msg.GetFollow() {
		return connect.NewError(connect.CodeInvalidArgument, nil)
	}
	if err := stream.Send(&pb.SubscribeEventsResponse{
		Record: &pb.RecordEnvelope{
			Seq: 1,
			Payload: &pb.RecordEnvelope_SemanticEvent{
				SemanticEvent: &pb.SemanticEvent{
					Kind: pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA,
					Text: "hello ",
				},
			},
		},
	}); err != nil {
		return err
	}
	if err := stream.Send(&pb.SubscribeEventsResponse{
		Record: &pb.RecordEnvelope{
			Seq: 2,
			Payload: &pb.RecordEnvelope_SemanticEvent{
				SemanticEvent: &pb.SemanticEvent{
					Kind: pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA,
					Text: "sandbox",
				},
			},
		},
	}); err != nil {
		return err
	}
	return stream.Send(&pb.SubscribeEventsResponse{
		Record: &pb.RecordEnvelope{
			Seq: 3,
			Payload: &pb.RecordEnvelope_ControlEvent{
				ControlEvent: &pb.ControlEvent{
					Kind:         pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL,
					RunState:     pb.RunState_RUN_STATE_SUCCEEDED,
					CleanupState: pb.CleanupState_CLEANUP_STATE_CONFIRMED,
				},
			},
		},
	})
}

func (d *fakeDaemon) GetRun(_ context.Context, req *connect.Request[pb.GetRunRequest]) (*connect.Response[pb.GetRunResponse], error) {
	return connect.NewResponse(&pb.GetRunResponse{
		RunId:               req.Msg.GetRunId(),
		NativeSessionHandle: "native-handle-1",
		State:               pb.RunState_RUN_STATE_SUCCEEDED,
		CleanupState:        pb.CleanupState_CLEANUP_STATE_CONFIRMED,
	}), nil
}

func TestSessionMultiTurnColdResumeAndUnifiedGateway(t *testing.T) {
	daemon := &fakeDaemon{}
	mux := http.NewServeMux()
	path, handler := agentdv1connect.NewDaemonServiceHandler(daemon)
	mux.Handle(path, handler)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	cli := session.NewClient(srv.URL, "secret-token", srv.Client())
	sess := cli.Open(session.Options{
		Runtime: "codex",
		Model:   "zcode/GLM-5.3-Flash",
		Workdir: "/srv/users/alice",
		Gateway: &session.GatewayConfig{
			BaseURL: "http://host.docker.internal:3425",
			APIKey:  "gw-key",
		},
		Sandbox: &session.SandboxConfig{
			Image:     "agentd-sandbox:local",
			ScopeID:   "user:alice",
			Lifecycle: pb.SandboxLifecycleMode_SANDBOX_LIFECYCLE_MODE_PER_RUN,
			IdleTTL:   60 * time.Second,
			ExtraMounts: []session.Mount{
				{HostPath: "/srv/shared", ContainerPath: "/shared", ReadOnly: false},
			},
		},
	})

	var streamed strings.Builder
	r1, err := sess.Send(t.Context(), "turn 1", func(delta string) { streamed.WriteString(delta) })
	if err != nil {
		t.Fatalf("turn 1: %v", err)
	}
	if r1.Text != "hello sandbox" || streamed.String() != "hello sandbox" || r1.NativeSessionHandle != "native-handle-1" {
		t.Fatalf("unexpected turn 1 result: %+v streamed=%q", r1, streamed.String())
	}

	r2, err := sess.Send(t.Context(), "turn 2")
	if err != nil {
		t.Fatalf("turn 2: %v", err)
	}
	if r2.State != pb.RunState_RUN_STATE_SUCCEEDED {
		t.Fatalf("unexpected turn 2 state: %s", r2.State)
	}

	if len(daemon.specs) != 2 {
		t.Fatalf("expected 2 specs, got %d", len(daemon.specs))
	}
	if daemon.auth[0] != "Bearer secret-token" {
		t.Fatalf("expected Bearer auth header, got %q", daemon.auth[0])
	}
	if daemon.specs[0].GetModelProvider().GetWireApi() != pb.ModelWireAPI_MODEL_WIRE_API_UNSPECIFIED {
		t.Fatalf("expected UNSPECIFIED wire_api for unified gateway auto-adaptation")
	}
	if daemon.specs[1].GetNativeSessionHandle() != "native-handle-1" || daemon.specs[1].GetSessionId() != daemon.specs[0].GetSessionId() {
		t.Fatalf("turn 2 did not preserve session/handle: %+v", daemon.specs[1])
	}
	if daemon.specs[0].GetWorkspace().GetSandbox().GetSandboxScopeId() != "user:alice" ||
		len(daemon.specs[0].GetWorkspace().GetSandbox().GetExtraMounts()) != 1 {
		t.Fatalf("sandbox config not propagated: %+v", daemon.specs[0].GetWorkspace())
	}
}
