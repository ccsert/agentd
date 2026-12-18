package local

import (
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
	"github.com/cenkalti/backoff/v4"
)

// Event projects the common chat fields while retaining the full record.
// Only a root event can end the current turn or run.
type Event struct {
	Record      *pb.RecordEnvelope
	Text        string
	Interaction *pb.InteractionRequest
	TurnEnded   bool
	Terminal    bool
}

// Err reports a turn or run failure, independently of subscription errors.
func (e Event) Err() error {
	if !e.Terminal && !e.TurnEnded {
		return nil
	}
	ctl := e.Record.GetControlEvent()
	if detail := ctl.GetFailure(); detail != nil {
		return &Failure{Detail: detail}
	}
	if e.Terminal && ctl.GetRunState() != pb.RunState_RUN_STATE_SUCCEEDED {
		return fmt.Errorf("run ended with state %s", ctl.GetRunState())
	}
	return nil
}

func project(rec *pb.RecordEnvelope) Event {
	e := Event{Record: rec}
	if len(rec.GetAgentPath()) > 0 {
		return e
	}
	if msg := rec.GetSemanticEvent(); msg.GetKind() == pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA {
		e.Text = msg.GetText()
	}
	switch c := rec.GetControlEvent(); c.GetKind() {
	case pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED:
		e.Interaction = c.GetInteraction()
	case pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED:
		e.TurnEnded = true
	case pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL:
		e.Terminal = true
	}
	return e
}

// Events follows a single stream. Break to detach without cancelling the
// run. Cursor advances before each yield. Persist it after handling the event.
// Iterator errors describe subscription failures. The terminal record carries
// the actual run outcome, including failure details.
func (s *Session) Events(ctx context.Context) iter.Seq2[Event, error] {
	return func(yield func(Event, error) bool) {
		if !s.reading.CompareAndSwap(false, true) {
			yield(Event{}, ErrAlreadyReading)
			return
		}
		defer s.reading.Store(false)
		if s.Cursor().RunID == "" {
			yield(Event{}, ErrNotStarted)
			return
		}
		policy := backoff.NewExponentialBackOff(backoff.WithInitialInterval(150*time.Millisecond), backoff.WithMaxInterval(2*time.Second), backoff.WithMaxElapsedTime(0))
		err := backoff.Retry(func() error {
			if err := ctx.Err(); err != nil {
				return backoff.Permanent(err)
			}
			err := s.readStream(ctx, yield)
			if err == nil {
				return nil
			}
			if ctx.Err() != nil {
				return backoff.Permanent(ctx.Err())
			}
			if connect.CodeOf(err) == connect.CodeUnavailable || errors.Is(err, io.ErrUnexpectedEOF) {
				return err
			}
			return backoff.Permanent(err)
		}, backoff.WithContext(backoff.WithMaxRetries(policy, 5), ctx))
		if err != nil {
			yield(Event{}, diagnose(err))
		}
	}
}

func (s *Session) readStream(ctx context.Context, yield func(Event, error) bool) error {
	c := s.Cursor()
	attempt, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := s.host.Client.SubscribeEvents(attempt, connect.NewRequest(&pb.SubscribeEventsRequest{
		RunId: c.RunID, StreamId: c.StreamID, AfterSeq: c.AfterSeq, Follow: true,
	}))
	if err != nil {
		return err
	}
	defer stream.Close()
	for stream.Receive() {
		if err := ctx.Err(); err != nil {
			return err
		}
		rec := stream.Msg().GetRecord()
		if rec.GetRunId() != c.RunID || rec.GetStreamId() != c.StreamID || rec.GetSeq() == 0 {
			return ErrStreamMismatch
		}
		if rec.Seq <= c.AfterSeq {
			continue
		}
		if rec.Seq != c.AfterSeq+1 {
			return fmt.Errorf("%w: expected sequence %d, received %d", ErrStreamMismatch, c.AfterSeq+1, rec.Seq)
		}
		e := project(rec)
		c.AfterSeq = rec.Seq
		s.mu.Lock()
		s.cursor = c
		if e.Terminal {
			s.ended = true
		}
		s.mu.Unlock()
		if !yield(e, nil) || e.Terminal {
			return nil
		}
	}
	if err := stream.Err(); err != nil {
		return err
	}
	// Clean EOF is normal when resuming at the end of a completed stream.
	// If the daemon closed ingress during a live turn, reconnect to the WAL.
	run, err := s.Status(ctx)
	if err != nil {
		return err
	}
	if run.StreamId != c.StreamID {
		return ErrStreamMismatch
	}
	if !terminal(run.State) || run.LatestSeq > c.AfterSeq {
		return io.ErrUnexpectedEOF
	}
	s.mu.Lock()
	s.ended = true
	s.mu.Unlock()
	return nil
}

// PendingInteractions recovers full prompts and options even when their events
// precede a saved cursor. This explicit WAL read never advances the live reader.
func (s *Session) PendingInteractions(ctx context.Context) ([]*pb.InteractionRequest, error) {
	run, err := s.Status(ctx)
	if err != nil {
		return nil, err
	}
	c := s.Cursor()
	if run.StreamId != c.StreamID {
		return nil, ErrStreamMismatch
	}
	if len(run.PendingInteractions) == 0 && !run.PendingInteractionsTruncated {
		return nil, nil
	}
	wanted := make(map[string]*pb.InteractionRequest)
	for _, summary := range run.PendingInteractions {
		wanted[summary.RequestId] = nil
	}
	replay, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := s.host.Client.SubscribeEvents(replay, connect.NewRequest(&pb.SubscribeEventsRequest{RunId: c.RunID, StreamId: c.StreamID}))
	if err != nil {
		return nil, diagnose(err)
	}
	defer stream.Close()
	for stream.Receive() {
		rec := stream.Msg().GetRecord()
		if rec.GetRunId() != c.RunID || rec.GetStreamId() != c.StreamID {
			return nil, ErrStreamMismatch
		}
		if rec.Seq > run.LatestSeq {
			break
		}
		ctl := rec.GetControlEvent()
		if req := ctl.GetInteraction(); req != nil && ctl.Kind == pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED {
			if _, ok := wanted[req.RequestId]; ok {
				wanted[req.RequestId] = req
			}
		}
		if rec.Seq == run.LatestSeq {
			break
		}
	}
	if err := stream.Err(); err != nil {
		return nil, diagnose(err)
	}
	current, err := s.Status(ctx)
	if err != nil {
		return nil, err
	}
	if current.StreamId != c.StreamID {
		return nil, ErrStreamMismatch
	}
	var out []*pb.InteractionRequest
	for _, summary := range current.PendingInteractions {
		req, ok := wanted[summary.RequestId]
		if !ok {
			continue
		} // Newer requests are delivered by the live subscription.
		if req == nil {
			return nil, errors.New("pending interaction is missing from the event log")
		}
		out = append(out, req)
	}
	if run.PendingInteractionsTruncated || current.PendingInteractionsTruncated {
		return out, errors.New("pending interaction list truncated")
	}
	return out, nil
}
