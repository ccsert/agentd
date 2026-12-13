package plugin

import (
	"context"
	"io"
	"strconv"
	"testing"
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const (
	requested = pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED
	resolved  = pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_RESOLVED
	turnEnd   = pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED
	terminal  = pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL
)

type interactionRPC struct {
	pb.DriverPluginServiceClient
	grpc.ServerStreamingClient[pb.StreamPluginRecordsResponse]
	records chan *pb.RecordEnvelope
	answers chan *pb.AnswerInteractionCommand
	respond func() (*pb.AnswerPluginInteractionResponse, error)
}

func (r *interactionRPC) StreamPluginRecords(context.Context, *pb.StreamPluginRecordsRequest, ...grpc.CallOption) (grpc.ServerStreamingClient[pb.StreamPluginRecordsResponse], error) {
	return r, nil
}

func (r *interactionRPC) Recv() (*pb.StreamPluginRecordsResponse, error) {
	record, ok := <-r.records
	if !ok {
		return nil, io.EOF
	}
	return &pb.StreamPluginRecordsResponse{Record: record}, nil
}

func (r *interactionRPC) AnswerPluginInteraction(_ context.Context, req *pb.AnswerPluginInteractionRequest, _ ...grpc.CallOption) (*pb.AnswerPluginInteractionResponse, error) {
	r.answers <- proto.CloneOf(req.GetAnswer())
	if r.respond != nil {
		return r.respond()
	}
	return &pb.AnswerPluginInteractionResponse{Accepted: true}, nil
}

func pluginFixture(t *testing.T) (*remoteSession, *interactionRPC) {
	t.Helper()
	rpc := &interactionRPC{records: make(chan *pb.RecordEnvelope, 16), answers: make(chan *pb.AnswerInteractionCommand, 16)}
	s := &remoteSession{rpc: rpc, events: make(chan *pb.RecordEnvelope, 16), streamDone: make(chan struct{})}
	ctx, cancel := context.WithCancel(t.Context())
	s.wg.Add(1)
	go s.pump(ctx)
	t.Cleanup(func() {
		cancel()
		close(rpc.records)
		<-s.streamDone
		s.wg.Wait()
	})
	return s, rpc
}

func pluginControl(turn string, kind pb.ControlEventKind, id string) *pb.RecordEnvelope {
	e := &pb.ControlEvent{Kind: kind}
	if kind == requested || kind == resolved {
		e.Interaction = &pb.InteractionRequest{RequestId: id, Kind: "approval", Prompt: "Approve this action?"}
	}
	return &pb.RecordEnvelope{TurnId: turn, Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: e}}
}

func nextInteraction(t *testing.T, s *remoteSession, kind pb.ControlEventKind) string {
	t.Helper()
	select {
	case rec := <-s.events:
		if rec.GetControlEvent().GetKind() != kind {
			t.Fatalf("want %s, got %v", kind, rec)
		}
		return rec.GetControlEvent().GetInteraction().GetRequestId()
	case <-time.After(3 * time.Second):
		t.Fatalf("missing %s", kind)
		return ""
	}
}

func TestPluginInteractionAcrossTurns(t *testing.T) {
	s, rpc := pluginFixture(t)
	ctx := t.Context()
	rpc.records <- pluginControl("first", requested, "native")
	first := nextInteraction(t, s, requested)
	if first != "native" {
		t.Fatal("first ID changed")
	}
	rpc.records <- pluginControl("first", requested, "native")
	if got := nextInteraction(t, s, requested); got != first {
		t.Fatal("pending retransmission changed ID")
	}
	answer := &pb.AnswerInteractionCommand{RequestId: first, Approved: true}
	if err := s.AnswerInteraction(ctx, answer); err != nil {
		t.Fatal(err)
	}
	if got := <-rpc.answers; !proto.Equal(got, answer) {
		t.Fatalf("first answer changed: %v", got)
	}
	// This plugin acknowledged the RPC but omitted its resolution echo.
	rpc.records <- pluginControl("first", turnEnd, "")
	nextInteraction(t, s, turnEnd)
	rpc.records <- pluginControl("second", requested, "native")
	second := nextInteraction(t, s, requested)
	if second == first || second == "" {
		t.Fatalf("reused host interaction ID %q", second)
	}
	if err := s.AnswerInteraction(ctx, answer); status.Code(err) != codes.FailedPrecondition || len(rpc.answers) != 0 {
		t.Fatalf("delivered a stale answer, err=%v", err)
	}
	// A late echo, with or without the old turn ID, cannot settle the new
	// interaction. Its retransmission must still have the same host ID.
	rpc.records <- pluginControl("first", resolved, "native")
	rpc.records <- pluginControl("", resolved, "native")
	rpc.records <- pluginControl("second", requested, "native")
	if got := nextInteraction(t, s, requested); got != second {
		t.Fatalf("pending retry changed ID: %q", got)
	}
	current := &pb.AnswerInteractionCommand{RequestId: second, SelectedOptions: []string{"deny"}}
	if err := s.AnswerInteraction(ctx, current); err != nil {
		t.Fatal(err)
	}
	if got := <-rpc.answers; got.GetRequestId() != "native" || got.GetSelectedOptions()[0] != "deny" || current.GetRequestId() != second {
		t.Fatalf("answer translation failed: %v / %v", got, current)
	}
	rpc.records <- pluginControl("second", resolved, "native")
	if got := nextInteraction(t, s, resolved); got != second {
		t.Fatalf("resolution ID %q, expected %q", got, second)
	}
	rpc.records <- pluginControl("second", resolved, "native")
	rpc.records <- pluginControl("second", turnEnd, "")
	nextInteraction(t, s, turnEnd)
}

func TestPluginInteractionFirstUnscopedAfterManyTurns(t *testing.T) {
	var p pluginInteractions
	for i := range 4097 {
		p.ids.Allocate(strconv.Itoa(i))
	}
	records, ok := p.project(pluginControl("", requested, "fresh"))
	if !ok || len(records) != 1 {
		t.Fatal("first unscoped request rejected")
	}
	id := records[0].GetControlEvent().GetInteraction().GetRequestId()
	records, ok = p.project(pluginControl("", resolved, "fresh"))
	if !ok || len(records) != 1 || records[0].GetControlEvent().GetInteraction().GetRequestId() != id {
		t.Fatal("first unscoped resolution lost")
	}
	if _, ok := p.project(pluginControl("", requested, "fresh")); ok {
		t.Fatal("reused unscoped native ID was ambiguous")
	}
}

func TestPluginInteractionAmbiguousPending(t *testing.T) {
	s, rpc := pluginFixture(t)
	rpc.records <- pluginControl("one", requested, "same")
	id := nextInteraction(t, s, requested)
	conflict := pluginControl("one", requested, "same")
	conflict.GetControlEvent().GetInteraction().Prompt = "Different question"
	rpc.records <- conflict
	nextInteraction(t, s, terminal)
	if err := s.AnswerInteraction(t.Context(), &pb.AnswerInteractionCommand{RequestId: id, Approved: true}); err == nil || len(rpc.answers) != 0 {
		t.Fatalf("ambiguous answer forwarded: %v", err)
	}
}

func TestPluginInteractionEndOnlyRetiresMatchingTurn(t *testing.T) {
	s, rpc := pluginFixture(t)
	rpc.records <- pluginControl("one", requested, "first")
	rpc.records <- pluginControl("two", requested, "other")
	nextInteraction(t, s, requested)
	nextInteraction(t, s, requested)
	rpc.records <- pluginControl("one", turnEnd, "")
	if got := nextInteraction(t, s, resolved); got != "first" {
		t.Fatalf("settled %q instead of first", got)
	}
	nextInteraction(t, s, turnEnd)
	if err := s.AnswerInteraction(t.Context(), &pb.AnswerInteractionCommand{RequestId: "other"}); err != nil {
		t.Fatal(err)
	}
}
