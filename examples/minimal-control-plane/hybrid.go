package main

import (
	"context"
	"errors"
	"strings"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"
)

func (m *minimalCP) SyncLocalRun(_ context.Context, req *connect.Request[pb.SyncLocalRunRequest]) (*connect.Response[pb.SyncLocalRunResponse], error) {
	owner, summary := req.Msg.GetMachineId(), req.Msg.GetRun()
	id := summary.GetRunId()
	if strings.TrimSpace(owner) == "" || strings.TrimSpace(id) == "" {
		return nil, invalid("machine_id and run.run_id are required")
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	r := m.runs[id]
	if r == nil {
		r = &runRecord{owner: owner, streams: make(map[string]*eventStream)}
		m.runs[id] = r
		m.runOrder = append(m.runOrder, r)
	} else if r.local == nil || r.owner != owner {
		return nil, connect.NewError(connect.CodeAlreadyExists, errors.New("run_id belongs to another run or machine"))
	}
	r.local = proto.CloneOf(summary)
	r.local.Origin = pb.RunOrigin_RUN_ORIGIN_LOCAL
	r.state, r.finalSummary = summary.GetState(), req.Msg.GetFinalSummary()
	if native := summary.GetNativeSessionHandle(); native != "" {
		r.native = native
	}
	m.notify()
	return connect.NewResponse(&pb.SyncLocalRunResponse{
		Accepted: true, CollaborationAllowed: m.allowsLocalCollaboration(),
	}), nil
}

func (m *minimalCP) PushLocalEvents(_ context.Context, req *connect.Request[pb.PushLocalEventsRequest]) (*connect.Response[pb.PushLocalEventsResponse], error) {
	owner, id, stream := req.Msg.GetMachineId(), req.Msg.GetRunId(), req.Msg.GetStreamId()
	if strings.TrimSpace(owner) == "" || strings.TrimSpace(id) == "" || strings.TrimSpace(stream) == "" {
		return nil, invalid("machine_id, run_id, and stream_id are required")
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	r := m.runs[id]
	if r == nil || r.local == nil || r.owner != owner {
		return nil, notFound("local run")
	}
	acked, err := m.ingestEvents(r, id, stream, req.Msg.GetRecords())
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&pb.PushLocalEventsResponse{AckedSeq: acked}), nil
}

func (m *minimalCP) SyncCapabilityBundle(_ context.Context, req *connect.Request[pb.SyncCapabilityBundleRequest]) (*connect.Response[pb.SyncCapabilityBundleResponse], error) {
	if strings.TrimSpace(req.Msg.GetMachineId()) == "" {
		return nil, invalid("machine_id is required")
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	resp := &pb.SyncCapabilityBundleResponse{}
	if m.bundle != nil && m.bundle.GetBundleVersion() != req.Msg.GetCurrentVersion() {
		resp.Changed, resp.Bundle = true, proto.CloneOf(m.bundle)
	}
	return connect.NewResponse(resp), nil
}

// Policy is read under m.mu when accepting a sync or routing a command.
func (m *minimalCP) allowsLocalCollaboration() bool {
	policy := m.bundle.GetPolicy()
	return policy == nil || policy.GetAllowSharedLocalCollaboration()
}

func (r *runRecord) sharesLocalRun() bool {
	return r.local.GetCollaborationMode() == pb.CollaborationMode_COLLABORATION_MODE_SHARED &&
		r.local.GetLocalSyncMode() == pb.LocalSyncMode_LOCAL_SYNC_MODE_FULL_REDACTED
}

func (r *runRecord) localRunFinished() bool {
	switch r.state {
	case pb.RunState_RUN_STATE_SUCCEEDED, pb.RunState_RUN_STATE_FAILED, pb.RunState_RUN_STATE_CANCELLED,
		pb.RunState_RUN_STATE_UNKNOWN_RECONCILING:
		return true
	default:
		return false
	}
}

func (r *runRecord) localWALFinished() bool {
	if !r.localRunFinished() {
		return false
	}
	latest := r.local.GetLatestSeq()
	if r.local.GetLocalSyncMode() != pb.LocalSyncMode_LOCAL_SYNC_MODE_FULL_REDACTED || latest == 0 {
		return true
	}
	stream := r.streams[r.local.GetStreamId()]
	return stream != nil && stream.acked >= latest
}
