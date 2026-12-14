package bottega

import (
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func (s *session) record() *pb.RecordEnvelope {
	s.seq++
	return &pb.RecordEnvelope{RunId: s.runID, SessionId: s.sessionID, NativeSessionId: s.handle, TurnId: s.turn, StreamId: s.stream, Seq: s.seq, ObservedAt: timestamppb.Now()}
}
func (s *session) emit(r *pb.RecordEnvelope) {
	if len(s.events) >= cap(s.events)-2 {
		s.overflow = true
		return
	}
	s.events <- r
}
func (s *session) semantic(e *pb.SemanticEvent) {
	r := s.record()
	r.Payload = &pb.RecordEnvelope_SemanticEvent{SemanticEvent: e}
	s.emit(r)
}
func (s *session) control(e *pb.ControlEvent) {
	r := s.record()
	r.Payload = &pb.RecordEnvelope_ControlEvent{ControlEvent: proto.CloneOf(e)}
	s.emit(r)
}

func (s *session) terminal() {
	defer close(s.events)
	for _, e := range []*pb.ControlEvent{
		{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_SESSION_CLOSED, CleanupState: s.cleanup},
		{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL, CleanupState: s.cleanup, RunState: s.state, Usage: s.usage, Failure: s.failure},
	} {
		r := s.record()
		r.Payload = &pb.RecordEnvelope_ControlEvent{ControlEvent: e}
		s.events <- r
	}
}
