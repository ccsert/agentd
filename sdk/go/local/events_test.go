package local

import (
	"context"
	"errors"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
)

type interruptedService struct {
	agentdv1connect.UnimplementedDaemonServiceHandler
	calls atomic.Int32
	mode  string
}

func (d *interruptedService) SubscribeEvents(_ context.Context, req *connect.Request[pb.SubscribeEventsRequest], stream *connect.ServerStream[pb.SubscribeEventsResponse]) error {
	n := d.calls.Add(1)
	if req.Msg.RunId != "run" || req.Msg.StreamId != "stream" || !req.Msg.Follow {
		return connect.NewError(connect.CodeInvalidArgument, errors.New("invalid stream selection"))
	}
	send := func(seq uint64, kind pb.ControlEventKind, child bool) error {
		rec := &pb.RecordEnvelope{RunId: "run", StreamId: "stream", Seq: seq, Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{Kind: kind}}}
		if child {
			rec.AgentPath = []string{"child"}
		}
		return stream.Send(&pb.SubscribeEventsResponse{Record: rec})
	}
	switch d.mode {
	case "denied":
		return connect.NewError(connect.CodePermissionDenied, errors.New("denied"))
	case "gap":
		return send(2, pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL, false)
	case "down":
		return connect.NewError(connect.CodeUnavailable, errors.New("down"))
	}
	if n == 1 && req.Msg.AfterSeq == 0 {
		if err := send(1, pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED, false); err != nil {
			return err
		}
		return connect.NewError(connect.CodeUnavailable, errors.New("stream interrupted"))
	}
	if n != 2 || req.Msg.AfterSeq != 1 {
		return connect.NewError(connect.CodeInvalidArgument, errors.New("wrong retry cursor"))
	}
	if err := send(1, pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED, false); err != nil {
		return err
	}
	if err := send(2, pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL, true); err != nil {
		return err
	}
	if err := send(3, pb.ControlEventKind_CONTROL_EVENT_KIND_RUNTIME_ENDED, false); err != nil {
		return err
	}
	return send(4, pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL, false)
}

func rpcHost(t *testing.T, svc agentdv1connect.DaemonServiceHandler) *Host {
	t.Helper()
	_, handler := agentdv1connect.NewDaemonServiceHandler(svc)
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	return &Host{Client: agentdv1connect.NewDaemonServiceClient(server.Client(), server.URL)}
}

func TestResumeBrokenEventStream(t *testing.T) {
	for _, mode := range []string{"retry", "denied", "gap", "down"} {
		t.Run(mode, func(t *testing.T) {
			d := &interruptedService{mode: mode}
			s := &Session{host: rpcHost(t, d), cursor: Cursor{RunID: "run", StreamID: "stream"}}
			deadline := 4 * time.Second
			if mode == "down" {
				deadline = 65 * time.Millisecond
			}
			ctx, cancel := context.WithTimeout(t.Context(), deadline)
			defer cancel()
			var seqs []uint64
			var got error
			for e, err := range s.Events(ctx) {
				if err != nil {
					got = err
					break
				}
				if e.Terminal != (e.Record.Seq == 4) || s.Cursor().AfterSeq != e.Record.Seq {
					t.Fatalf("bad projection %+v", e)
				}
				seqs = append(seqs, e.Record.Seq)
				for _, readerErr := range s.Events(ctx) {
					if !errors.Is(readerErr, ErrAlreadyReading) {
						t.Fatal(readerErr)
					}
				}
			}
			if mode == "retry" {
				if got != nil || d.calls.Load() != 2 || !slices.Equal(seqs, []uint64{1, 2, 3, 4}) {
					t.Fatalf("replay: %v %v", seqs, got)
				}
				return
			}
			if mode == "denied" && connect.CodeOf(got) != connect.CodePermissionDenied || mode == "gap" && !errors.Is(got, ErrStreamMismatch) || mode == "down" && !errors.Is(got, context.DeadlineExceeded) {
				t.Fatalf("%s returned %v", mode, got)
			}
			if d.calls.Load() != 1 || s.Cursor().AfterSeq != 0 {
				t.Fatalf("unexpected retry or progress %d %+v", d.calls.Load(), s.Cursor())
			}
		})
	}
}

type olderService struct {
	agentdv1connect.UnimplementedDaemonServiceHandler
}

func (*olderService) ProbeRuntimes(_ context.Context, req *connect.Request[pb.ProbeRuntimesRequest]) (*connect.Response[pb.ProbeRuntimesResponse], error) {
	switch req.Msg.GetLevel() {
	case pb.ProbeLevel_PROBE_LEVEL_LOCAL:
		return connect.NewResponse(&pb.ProbeRuntimesResponse{Runtimes: []*pb.RuntimeDescriptor{
			{RuntimeId: "missing"}, {RuntimeId: "one", Installed: true}, {RuntimeId: "bad", ProbeError: "failed"},
		}}), nil
	case pb.ProbeLevel_PROBE_LEVEL_MODELS:
		if !slices.Equal(req.Msg.RuntimeIds, []string{"one"}) {
			return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("expected one runtime"))
		}
		return connect.NewResponse(&pb.ProbeRuntimesResponse{Runtimes: []*pb.RuntimeDescriptor{
			{RuntimeId: "one", Installed: true, Models: []*pb.ModelDescriptor{{Id: "model", ReasoningEfforts: []string{"low", "high"}}}},
		}}), nil
	}
	return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("unexpected probe"))
}

func (*olderService) StartRun(_ context.Context, req *connect.Request[pb.StartRunRequest]) (*connect.Response[pb.StartRunResponse], error) {
	if req.Msg.Spec.ApprovalMode != "auto" || req.Msg.Spec.UserQuestionsMode != "host" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("auto must keep user questions"))
	}
	denial := connect.NewError(connect.CodeFailedPrecondition, errors.New("localized reason"))
	detail, _ := connect.NewErrorDetail(&pb.FailureDetail{Code: pb.FailureCode_FAILURE_CODE_WORKSPACE_ACCESS_DENIED})
	denial.AddDetail(detail)
	return nil, denial
}

func TestDiscoveryAndFailureCompatibility(t *testing.T) {
	host := rpcHost(t, &olderService{})
	rows, err := host.Runtimes(t.Context())
	if err == nil || len(rows) != 1 || rows[0].RuntimeId != "one" {
		t.Fatalf("partial discovery %v %v", rows, err)
	}
	details, err := host.Models(t.Context(), "one")
	if err != nil || !slices.Equal(details.Models[0].ReasoningEfforts, []string{"low", "high"}) {
		t.Fatalf("models %v %v", details, err)
	}
	if _, err := host.NewSession(t.Context(), SessionOptions{}); !errors.Is(err, ErrRuntimeRequired) {
		t.Fatal(err)
	}
	session, err := host.NewSession(t.Context(), SessionOptions{Runtime: "one", ApprovalMode: "auto", Directory: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	err = session.Send(t.Context(), "hi")
	if !errors.Is(err, ErrWorkspaceDenied) || connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("lost reason %v", err)
	}
	var failure *Failure
	if !errors.As(accepted(&pb.CommandResult{Accepted: false}), &failure) || failure.Receipt == nil {
		t.Fatal("lost rejection")
	}
	if _, err := host.Resume(t.Context(), Cursor{RunID: "run", AfterSeq: 2}); !errors.Is(err, ErrStreamMismatch) {
		t.Fatal(err)
	}
}
