// SPDX-License-Identifier: Apache-2.0

package driverkit

import (
	"sync"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Records is a session-local replay buffer. Once appended, records are immutable.
type Records struct {
	ID, StreamID string
	run, session string

	mu      sync.Mutex
	entries []*agentdv1.RecordEnvelope
	changed chan struct{}
	ended   bool
}

func NewRecords(spec *agentdv1.RunSpec) *Records {
	return &Records{
		ID: uuid.NewString(), StreamID: uuid.NewString(),
		run: spec.GetRunId(), session: spec.GetSessionId(), changed: make(chan struct{}),
	}
}

func (r *Records) OpenResponse(caps *agentdv1.RuntimeCapabilities) *agentdv1.OpenPluginSessionResponse {
	return &agentdv1.OpenPluginSessionResponse{PluginSessionId: r.ID, StreamId: r.StreamID, EffectiveCapabilities: caps}
}

func (r *Records) Control(turn string, event *agentdv1.ControlEvent) {
	r.Append(&agentdv1.RecordEnvelope{TurnId: turn, Payload: &agentdv1.RecordEnvelope_ControlEvent{ControlEvent: event}})
}

func (r *Records) Append(record *agentdv1.RecordEnvelope) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.ended {
		return
	}
	record.StreamId, record.RunId, record.SessionId = r.StreamID, r.run, r.session
	record.Seq = uint64(len(r.entries)) + 1
	record.ObservedAt = timestamppb.Now()
	r.entries = append(r.entries, record)
	r.ended = record.GetControlEvent().GetKind() == agentdv1.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL
	close(r.changed)
	r.changed = make(chan struct{})
}

func (r *Records) Stream(after uint64, stream agentdv1.DriverPluginService_StreamPluginRecordsServer) error {
	ctx := stream.Context()
	for {
		r.mu.Lock()
		changed, ended := r.changed, r.ended
		var batch []*agentdv1.RecordEnvelope
		if after < uint64(len(r.entries)) {
			batch = r.entries[after:]
		}
		r.mu.Unlock()

		for _, record := range batch {
			if err := stream.Send(&agentdv1.StreamPluginRecordsResponse{Record: record}); err != nil {
				return err
			}
			after = record.GetSeq()
		}
		if ended {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-changed:
		}
	}
}
