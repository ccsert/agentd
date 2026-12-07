package main

import (
	"context"
	"errors"
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
)

func (m *minimalCP) PushEvents(_ context.Context, req *connect.Request[pb.PushEventsRequest]) (*connect.Response[pb.PushEventsResponse], error) {
	resp, err := m.pushEvents(req.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(resp), nil
}

func (m *minimalCP) pushEvents(req *pb.PushEventsRequest) (*pb.PushEventsResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	r := m.runs[req.GetRunId()]
	now := time.Now()
	// WAL and completion travel on independent RPCs. The completed lease can
	// still upload its remaining records (including the terminal envelope).
	if !r.accepts(req.GetMachineId(), req.GetLeaseEpoch(), now) {
		return &pb.PushEventsResponse{Fenced: true}, nil
	}
	id := req.GetStreamId()
	if id == "" {
		return nil, invalid("stream_id is required")
	}
	stream := m.streams[id]
	if stream != nil && stream.runID != req.GetRunId() {
		return nil, invalid("stream_id belongs to another run")
	}
	for _, record := range req.GetRecords() {
		if record.GetRunId() != req.GetRunId() || record.GetStreamId() != id || record.GetSeq() == 0 {
			return nil, invalid("record must match the run and stream and have a positive sequence")
		}
	}
	if stream == nil {
		stream = &eventStream{runID: req.GetRunId(), records: make(map[uint64]*pb.RecordEnvelope)}
		m.streams[id], r.streams[id] = stream, stream
	}
	for _, record := range req.GetRecords() {
		if stream.records[record.GetSeq()] == nil {
			stream.records[record.GetSeq()] = record
		}
	}
	r.confirm()
	before := stream.acked
	for stream.acked < ^uint64(0) {
		record := stream.records[stream.acked+1]
		if record == nil {
			break
		}
		stream.acked++
		r.records = append(r.records, record)
		if native := record.GetNativeSessionId(); native != "" {
			r.native = native
		}
		if record.GetControlEvent().GetKind() == pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL {
			stream.terminal = record
		}
	}
	if stream.acked != before {
		m.notify()
	}
	return &pb.PushEventsResponse{AckedSeq: stream.acked}, nil
}

func (r *runRecord) accepts(owner string, epoch int64, now time.Time) bool {
	return r != nil && owner != "" && r.owner == owner && r.epoch == epoch &&
		(r.active(owner, now) || r.completion.GetMachineId() == owner)
}

func (m *minimalCP) CompleteRun(_ context.Context, req *connect.Request[pb.CompleteRunRequest]) (*connect.Response[pb.CompleteRunResponse], error) {
	resp, err := m.completeRun(req.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(resp), nil
}

func (m *minimalCP) completeRun(req *pb.CompleteRunRequest) (*pb.CompleteRunResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	r := m.runs[req.GetRunId()]
	if r != nil && r.completion.GetMachineId() != "" && r.owner == req.GetMachineId() && req.GetLeaseEpoch() > r.epoch {
		return nil, connect.NewError(connect.CodeAlreadyExists, errors.New("run completed under a different lease"))
	}
	if !r.accepts(req.GetMachineId(), req.GetLeaseEpoch(), time.Now()) {
		return &pb.CompleteRunResponse{Fenced: true}, nil
	}
	if r.completion != nil {
		return &pb.CompleteRunResponse{Accepted: true}, nil
	}
	switch req.GetTerminalState() {
	case pb.RunState_RUN_STATE_SUCCEEDED, pb.RunState_RUN_STATE_FAILED, pb.RunState_RUN_STATE_CANCELLED:
	default:
		return nil, invalid("terminal_state must be succeeded, failed, or cancelled")
	}
	m.finish(r, req)
	return &pb.CompleteRunResponse{Accepted: true}, nil
}

func (m *minimalCP) finish(r *runRecord, result *pb.CompleteRunRequest) {
	r.state, r.completion = result.GetTerminalState(), result
	if native := result.GetNativeSessionHandle(); native != "" {
		r.native = native
	}
	m.notify()
	m.logger.Info("run completed", "run_id", result.GetRunId(), "state", result.GetTerminalState(), "epoch", r.epoch)
}

// The driver can emit its own terminal frame before the kernel finishes
// cleanup. The kernel's final WAL envelope uses the completion timestamp.
func (r *runRecord) finishedWAL() bool {
	if r.ended {
		return true
	}
	if r.completion == nil {
		return false
	}
	for _, s := range r.streams {
		frame := s.terminal
		if frame == nil || frame.GetControlEvent().GetRunState() != r.completion.GetTerminalState() {
			continue
		}
		if completed := r.completion.GetCompletedAt(); completed == nil ||
			(frame.GetObservedAt() != nil && frame.GetObservedAt().AsTime().Equal(completed.AsTime())) {
			return true
		}
	}
	return false
}

func (m *minimalCP) follow(ctx context.Context, id string, emit func(*pb.RecordEnvelope) error) error {
	cursor := 0
	for {
		m.mu.Lock()
		r := m.runs[id]
		m.expireLeases(time.Now())
		// The records are append-only. Published elements never change.
		batch, changed := r.records[cursor:], m.changed
		done := r.finishedWAL()
		m.mu.Unlock()
		for _, record := range batch {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := emit(record); err != nil {
				return err
			}
		}
		cursor += len(batch)
		if done {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-changed:
		case <-time.After(time.Second): // Also notice leases expiring during silence.
		}
	}
}
