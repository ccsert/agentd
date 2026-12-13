package chaos_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	rpc "agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
)

// Connect uses HTTP/1.1 here, while Java sends gRPC over cleartext HTTP/2.
func directServer(t *testing.T, handler http.Handler) string {
	t.Helper()
	s := httptest.NewUnstartedServer(handler)
	s.Config.Protocols = &http.Protocols{}
	s.Config.Protocols.SetHTTP1(true)
	s.Config.Protocols.SetUnencryptedHTTP2(true)
	s.Start()
	t.Cleanup(s.Close)
	return s.URL
}

type enrollmentPlane struct {
	rpc.UnimplementedControlPlaneServiceHandler
	calls atomic.Int32
	mode  string
}

func (p *enrollmentPlane) EnrollMachine(_ context.Context, r *connect.Request[pb.EnrollMachineRequest]) (*connect.Response[pb.EnrollMachineResponse], error) {
	p.calls.Add(1)
	req := r.Msg
	if req.GetEnrollmentToken() != directEnrollment || r.Header().Get("Authorization") != "" ||
		req.GetRequestedMachineId() != "requested-node" || req.GetMachine().GetMachineId() != "requested-node" ||
		req.GetDisplayName() != "Client example" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("unexpected enrollment fields"))
	}
	reply := &pb.EnrollMachineResponse{MachineId: "assigned-node", ControlPlaneToken: directIssued}
	switch p.mode {
	case "invalid-override":
		reply.ControlPlaneEndpoint = "http://example.invalid"
	case "incomplete":
		reply.ControlPlaneToken = ""
	case "error":
		return nil, connect.NewError(connect.CodeUnavailable, errors.New("rejected "+directEnrollment))
	}
	return connect.NewResponse(reply), nil
}

func testDirectEnrollment(t *testing.T, c directClient) {
	for _, mode := range []string{"assigned", "invalid-override", "incomplete", "error"} {
		t.Run(mode, func(t *testing.T) {
			plane := &enrollmentPlane{mode: mode}
			_, handler := rpc.NewControlPlaneServiceHandler(plane)
			url := directServer(t, http.StripPrefix("/gateway", handler))
			env := []string{"AGENTD_CONTROL_PLANE_URL=" + url + "/gateway/", "AGENTD_ENROLL_TOKEN=" + directEnrollment,
				"AGENTD_MACHINE_ID=requested-node", "AGENTD_DISPLAY_NAME=Client example"}
			ok := mode == "assigned"
			out := c.invoke(t, "http://127.0.0.1:0", env, ok, "enroll")
			if plane.calls.Load() != 1 || ok && (!strings.Contains(out, "assigned-node") || strings.Contains(out, "requested-node")) ||
				!ok && strings.TrimSpace(out) != "" {
				t.Fatalf("unexpected enrollment result after %d request(s)", plane.calls.Load())
			}
		})
	}
}

const directCursor uint64 = 9007199254740993

type directReplay struct {
	rpc.UnimplementedDaemonServiceHandler
	attempts atomic.Int32
}

func (s *directReplay) SubscribeEvents(_ context.Context, r *connect.Request[pb.SubscribeEventsRequest], stream *connect.ServerStream[pb.SubscribeEventsResponse]) error {
	attempt := s.attempts.Add(1)
	if r.Header().Get("Authorization") != "Bearer "+directBearer || r.Msg.GetRunId() != "check" ||
		r.Msg.GetStreamId() != "precision" || r.Msg.GetFollow() ||
		r.Msg.GetAfterSeq() != directCursor+uint64(attempt-1) || attempt > 2 {
		return connect.NewError(connect.CodeInvalidArgument, errors.New("unexpected resume position"))
	}
	send := func(rec *pb.RecordEnvelope, seq uint64) error {
		rec.RunId, rec.StreamId, rec.Seq = "check", "precision", seq
		return stream.Send(&pb.SubscribeEventsResponse{Record: rec})
	}
	// Duplicate the last delivered record after reconnecting, then send a failed
	// terminal event. Both clients must show the record once and exit nonzero.
	if err := send(isolationText("first-delivery"), directCursor+1); err != nil {
		return err
	}
	if attempt == 1 {
		return connect.NewError(connect.CodeUnavailable, errors.New("interrupted after one record"))
	}
	return send(&pb.RecordEnvelope{Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
		Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL, RunState: pb.RunState_RUN_STATE_FAILED,
	}}}, directCursor+2)
}

func testDirectResume(t *testing.T, c directClient) {
	replay := new(directReplay)
	_, handler := rpc.NewDaemonServiceHandler(replay)
	url := directServer(t, handler)
	out := c.invoke(t, url, nil, false, "events", "check", "precision", strconv.FormatUint(directCursor, 10))
	checkDirectSeq(t, out, []uint64{directCursor + 1, directCursor + 2})
	if replay.attempts.Load() != 2 || strings.Count(out, "first-delivery") != 1 {
		t.Fatal("unexpected delivery after interruption")
	}
	for _, bad := range []string{"-1", "18446744073709551616"} {
		c.invoke(t, url, nil, false, "events", "check", "precision", bad)
	}
	if replay.attempts.Load() != 2 {
		t.Fatal("invalid cursor reached server")
	}
}
