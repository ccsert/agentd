package cpkit

import (
	"context"
	"slices"
	"strings"
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"
)

type interactionKey struct {
	stream, request string
}

type stream struct {
	runID    string
	acked    uint64
	received map[uint64]*pb.RecordEnvelope
	terminal *pb.RecordEnvelope
}

type Callbacks struct {
	OnRecord      func(*pb.RecordEnvelope) error
	OnInteraction func(*pb.RecordEnvelope) error // Requested or resolved.
	OnComplete    func(*pb.CompleteRunRequest) error
}

func (k *Kit) GetRun(runID string) (Run, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	r := k.runs[runID]
	if r == nil {
		return Run{}, missing("run")
	}
	k.expireLocked(r, time.Now())
	result := Run{
		ID: runID, MachineID: r.machine, RuntimeID: r.spec.GetRuntimeId(), Model: r.spec.GetModel(),
		State: r.state, Completion: proto.CloneOf(r.completion), CompletionReady: r.walDone,
	}
	keys := make([]interactionKey, 0, len(r.interactions))
	for key := range r.interactions {
		keys = append(keys, key)
	}
	slices.SortFunc(keys, func(a, b interactionKey) int {
		if a.stream != b.stream {
			return strings.Compare(a.stream, b.stream)
		}
		return strings.Compare(a.request, b.request)
	})
	for _, key := range keys {
		result.Pending = append(result.Pending, proto.CloneOf(r.interactions[key]))
	}
	return result, nil
}

// ReadRunEvents returns a bounded slice of contiguous event copies starting at afterIndex.
// It returns the next index cursor and a snapshot of the Run metadata.
func (k *Kit) ReadRunEvents(runID string, afterIndex int, limit int) ([]*pb.RecordEnvelope, int, Run, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	r := k.runs[runID]
	if r == nil {
		return nil, 0, Run{}, missing("run")
	}
	k.expireLocked(r, time.Now())
	if afterIndex < 0 {
		afterIndex = 0
	}
	if afterIndex > len(r.events) {
		afterIndex = len(r.events)
	}
	if limit <= 0 || limit > 200 {
		limit = 100
	}
	end := min(len(r.events), afterIndex+limit)
	out := make([]*pb.RecordEnvelope, 0, end-afterIndex)
	for _, rec := range r.events[afterIndex:end] {
		out = append(out, proto.CloneOf(rec))
	}
	snap := Run{
		ID: runID, MachineID: r.machine, RuntimeID: r.spec.GetRuntimeId(), Model: r.spec.GetModel(),
		State: r.state, CompletionReady: r.walDone,
	}
	return out, end, snap, nil
}

// WaitRunEvents returns immediately when events after afterIndex are available
// or the Run has completed. Otherwise it blocks until new events arrive, the
// Run completes, or ctx expires, returning the latest snapshot without error on
// context expiry so interactive long-poll loops can return cleanly.
func (k *Kit) WaitRunEvents(ctx context.Context, runID string, afterIndex, limit int) ([]*pb.RecordEnvelope, int, Run, error) {
	if afterIndex < 0 {
		afterIndex = 0
	}
	if limit <= 0 || limit > 200 {
		limit = 100
	}
	for {
		k.mu.Lock()
		r := k.runs[runID]
		if r == nil {
			k.mu.Unlock()
			return nil, afterIndex, Run{}, missing("run")
		}
		k.expireLocked(r, time.Now())
		available := len(r.events) > afterIndex
		done := r.walDone
		changed := k.changed
		if available || done || ctx.Err() != nil {
			end := min(len(r.events), afterIndex+limit)
			if end < afterIndex {
				end = afterIndex
			}
			out := make([]*pb.RecordEnvelope, 0, end-afterIndex)
			if afterIndex < len(r.events) {
				for _, rec := range r.events[afterIndex:end] {
					out = append(out, proto.CloneOf(rec))
				}
			}
			snap := Run{
				ID: runID, MachineID: r.machine, RuntimeID: r.spec.GetRuntimeId(), Model: r.spec.GetModel(),
				State: r.state, CompletionReady: r.walDone,
			}
			k.mu.Unlock()
			return out, end, snap, nil
		}
		k.mu.Unlock()
		if err := waitChange(ctx, changed, time.Time{}); err != nil {
			out, next, snap, readErr := k.ReadRunEvents(runID, afterIndex, limit)
			if readErr != nil {
				return nil, afterIndex, Run{}, readErr
			}
			return out, next, snap, nil
		}
	}
}

// WatchRun replays a Run's contiguous event history, then follows live events.
// Each invocation starts at the beginning. Callbacks run outside the Kit lock
// and receive copies. A callback that waits for an acknowledgment should use
// its own context deadline. Continue until the terminal WAL and receipt agree.
func (k *Kit) WatchRun(ctx context.Context, runID string, callbacks Callbacks) error {
	cursor := 0
	for {
		k.mu.Lock()
		r := k.runs[runID]
		if r == nil {
			k.mu.Unlock()
			return missing("run")
		}
		k.expireLocked(r, time.Now())
		// Published entries are immutable. Appends cannot change this prefix.
		batch, done := r.events[cursor:], r.walDone
		completion, changed := r.completion, k.changed
		deadline := r.expires
		if completion != nil {
			deadline = time.Time{}
		}
		k.mu.Unlock()
		for _, record := range batch {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := emitRecord(callbacks, record); err != nil {
				return err
			}
		}
		cursor += len(batch)
		if done {
			if callbacks.OnComplete != nil {
				return callbacks.OnComplete(proto.CloneOf(completion))
			}
			return nil
		}
		if err := waitChange(ctx, changed, deadline); err != nil {
			return err
		}
	}
}

func emitRecord(callbacks Callbacks, record *pb.RecordEnvelope) error {
	if callbacks.OnRecord != nil {
		if err := callbacks.OnRecord(proto.CloneOf(record)); err != nil {
			return err
		}
	}
	if callbacks.OnInteraction != nil && isInteraction(record.GetControlEvent().GetKind()) {
		return callbacks.OnInteraction(proto.CloneOf(record))
	}
	return nil
}

func isInteraction(kind pb.ControlEventKind) bool {
	return kind == pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED ||
		kind == pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_RESOLVED
}

func (k *Kit) PushEvents(ctx context.Context, req *connect.Request[pb.PushEventsRequest]) (*connect.Response[pb.PushEventsResponse], error) {
	id := req.Msg.GetMachineId()
	if err := k.authenticate(ctx, id, req.Header()); err != nil {
		return nil, err
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	r := k.runs[req.Msg.GetRunId()]
	if req.Msg.GetLeaseEpoch() != k.epoch || !r.accepts(id, time.Now()) || r.completion.GetNoEventStream() {
		return connect.NewResponse(&pb.PushEventsResponse{Fenced: true}), nil
	}
	acked, err := k.ingestLocked(r, req.Msg.GetStreamId(), req.Msg.GetRecords())
	if err != nil {
		return nil, err
	}
	k.confirmLocked(r)
	return connect.NewResponse(&pb.PushEventsResponse{AckedSeq: acked}), nil
}

func (k *Kit) ingestLocked(r *run, id string, records []*pb.RecordEnvelope) (uint64, error) {
	const window = 4096
	runID := r.spec.GetRunId()
	s := k.streams[id]
	switch {
	case id == "":
		return 0, invalid("stream_id is required")
	case s == nil:
		s = &stream{runID: runID, received: make(map[uint64]*pb.RecordEnvelope)}
	case s.runID != runID:
		return 0, invalid("stream_id belongs to another run")
	}
	for _, record := range records {
		seq := record.GetSeq()
		if seq == 0 || record.GetRunId() != runID || record.GetStreamId() != id {
			return 0, invalid("record must match the run and stream and have a positive sequence")
		}
		if seq > s.acked && seq-s.acked > window {
			return 0, invalid("record exceeds the stream reorder window")
		}
	}
	k.streams[id], r.streams[id] = s, s
	for _, record := range records {
		seq := record.GetSeq()
		if seq > s.acked && s.received[seq] == nil {
			s.received[seq] = proto.CloneOf(record)
		}
	}
	before := s.acked
	for s.acked != ^uint64(0) {
		next := s.acked + 1
		record := s.received[next]
		if record == nil {
			break
		}
		delete(s.received, next)
		s.acked = next
		r.events = append(r.events, record)
		r.project(record)
		if len(record.GetAgentPath()) == 0 && record.GetControlEvent().GetKind() == pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL {
			s.terminal = record
			r.updateWALDone()
		}
	}
	if before != s.acked {
		k.notifyLocked()
	}
	return s.acked, nil
}

func (r *run) project(record *pb.RecordEnvelope) {
	control := record.GetControlEvent()
	request := control.GetInteraction()
	id := request.GetRequestId()
	if r.completion != nil || id == "" || !isInteraction(control.GetKind()) {
		return
	}
	key := interactionKey{stream: record.GetStreamId(), request: id}
	if control.GetKind() == pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED {
		if r.interactions[key] == nil {
			r.interactions[key] = request
		}
		r.state = pb.RunState_RUN_STATE_WAITING_INTERACTION
	} else if r.interactions[key] != nil {
		delete(r.interactions, key)
		if len(r.interactions) == 0 {
			r.state = pb.RunState_RUN_STATE_RUNNING
		}
	}
}

func (k *Kit) CompleteRun(ctx context.Context, req *connect.Request[pb.CompleteRunRequest]) (*connect.Response[pb.CompleteRunResponse], error) {
	id := req.Msg.GetMachineId()
	if err := k.authenticate(ctx, id, req.Header()); err != nil {
		return nil, err
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	r := k.runs[req.Msg.GetRunId()]
	if req.Msg.GetLeaseEpoch() != k.epoch || !r.accepts(id, time.Now()) {
		return connect.NewResponse(&pb.CompleteRunResponse{Fenced: true}), nil
	}
	if r.completion != nil {
		return connect.NewResponse(&pb.CompleteRunResponse{Accepted: true}), nil
	}
	switch req.Msg.GetTerminalState() {
	case pb.RunState_RUN_STATE_SUCCEEDED, pb.RunState_RUN_STATE_FAILED, pb.RunState_RUN_STATE_CANCELLED, pb.RunState_RUN_STATE_UNKNOWN_RECONCILING:
	default:
		return nil, invalid("terminal run state is required")
	}
	if req.Msg.GetNoEventStream() {
		if req.Msg.GetTerminalState() != pb.RunState_RUN_STATE_FAILED || len(r.streams) != 0 {
			return nil, invalid("no_event_stream requires a failed startup with no event stream")
		}
		r.walDone = true
	}
	k.finishLocked(r, proto.CloneOf(req.Msg))
	return connect.NewResponse(&pb.CompleteRunResponse{Accepted: true}), nil
}

func (k *Kit) finishLocked(r *run, completion *pb.CompleteRunRequest) {
	r.state, r.completion = completion.GetTerminalState(), completion
	clear(r.interactions)
	r.updateWALDone()
	k.notifyLocked()
}

func (r *run) updateWALDone() {
	if r.walDone || r.completion == nil {
		return
	}
	for _, s := range r.streams {
		frame := s.terminal
		if frame.GetControlEvent().GetRunState() != r.completion.GetTerminalState() {
			continue
		}
		completed := r.completion.GetCompletedAt()
		if completed == nil || (frame.GetObservedAt() != nil && frame.GetObservedAt().AsTime().Equal(completed.AsTime())) {
			r.walDone = true
			return
		}
	}
}
