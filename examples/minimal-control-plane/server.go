package main

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	leaseTTL   = 60 * time.Second
	pollRetry  = time.Second
	rpcIOGrace = 5 * time.Second
)

type minimalCP struct {
	mu       sync.Mutex
	changed  chan struct{}
	machines map[string]*machine
	runs     map[string]*runRecord
	runOrder []*runRecord
	streams  map[string]*eventStream
	commands map[string]*queuedCommand
	bundle   *pb.CapabilityBundle
	pollOnly bool
	logger   *slog.Logger
	endpoint string
}

type machine struct {
	descriptor              *pb.MachineDescriptor
	activeRunCount          int32
	lastSeen                time.Time
	attached                *attachment
	capabilityBundleVersion string
}

type runRecord struct {
	spec         *pb.RunSpec
	local        *pb.RunSummary
	finalSummary string
	target       string
	owner        string
	epoch        int64
	expires      time.Time
	lastClaim    time.Time
	assignedOn   *attachment
	confirmed    bool
	state        pb.RunState
	completion   *pb.CompleteRunRequest
	ended        bool
	native       string
	streams      map[string]*eventStream
	records      []*pb.RecordEnvelope
	commands     []*queuedCommand
}

type eventStream struct {
	runID    string
	records  map[uint64]*pb.RecordEnvelope
	acked    uint64
	terminal *pb.RecordEnvelope
}

type queuedCommand struct {
	envelope *pb.CommandEnvelope
	epoch    int64
	sentOn   *attachment
	result   *pb.CommandResult
}

func newMinimalCP(logger *slog.Logger, pollOnly bool) *minimalCP {
	return &minimalCP{
		machines: make(map[string]*machine), runs: make(map[string]*runRecord),
		streams: make(map[string]*eventStream), commands: make(map[string]*queuedCommand),
		changed: make(chan struct{}), pollOnly: pollOnly, logger: logger,
	}
}

// notify and the state helpers below run with m.mu held. Readers can take a
// snapshot, then wait on changed without losing updates between those steps.
func (m *minimalCP) notify() {
	close(m.changed)
	m.changed = make(chan struct{})
}

func (m *minimalCP) EnrollMachine(_ context.Context, req *connect.Request[pb.EnrollMachineRequest]) (*connect.Response[pb.EnrollMachineResponse], error) {
	if req.Msg.GetEnrollmentToken() == "" {
		return nil, invalid("enrollment_token is required")
	}
	desc := req.Msg.GetMachine()
	id := req.Msg.GetRequestedMachineId()
	if id == "" {
		id = desc.GetMachineId()
	}
	if id == "" {
		return nil, invalid("requested_machine_id or machine.machine_id is required")
	}
	m.mu.Lock()
	if m.machines[id] == nil {
		m.machines[id] = &machine{}
	}
	if prior := m.machines[id].descriptor; prior != nil && prior.GetHeartbeatOnly() != desc.GetHeartbeatOnly() {
		m.mu.Unlock()
		return nil, invalid("connection mode differs from machine binding")
	}
	if desc != nil {
		cloned := proto.CloneOf(desc)
		cloned.MachineId = id
		m.machines[id].descriptor = cloned
	} else {
		m.machines[id].descriptor = &pb.MachineDescriptor{MachineId: id}
	}
	if desc.GetHeartbeatOnly() {
		m.machines[id].lastSeen = time.Time{}
	} else {
		m.machines[id].lastSeen = time.Now()
	}
	bundle := proto.CloneOf(m.bundle)
	m.notify()
	m.mu.Unlock()

	syncMode, dispatch := pb.LocalSyncMode_LOCAL_SYNC_MODE_FULL_REDACTED, "isolated_only"
	var capabilities []string
	if desc.GetHeartbeatOnly() {
		syncMode, dispatch = pb.LocalSyncMode_LOCAL_SYNC_MODE_OFF, "disabled"
		capabilities = []string{"heartbeat_only", "sync_capability_bundle"}
	}
	m.logger.Info("machine enrolled", "machine_id", id, "display_name", req.Msg.GetDisplayName())
	return connect.NewResponse(&pb.EnrollMachineResponse{
		MachineId:                     id,
		ServerCapabilities:            capabilities,
		ControlPlaneToken:             "minimal-cp-token-" + id,
		ControlPlaneEndpoint:          m.endpoint,
		RecommendedLocalSyncMode:      syncMode,
		RecommendedRemoteDispatchMode: dispatch,
		CapabilityBundle:              bundle,
	}), nil
}

func (m *minimalCP) RegisterMachine(_ context.Context, req *connect.Request[pb.RegisterMachineRequest]) (*connect.Response[pb.RegisterMachineResponse], error) {
	desc := req.Msg.GetMachine()
	id := desc.GetMachineId()
	if id == "" {
		return nil, invalid("machine_id is required")
	}
	m.mu.Lock()
	if m.machines[id] == nil {
		m.machines[id] = &machine{}
	}
	if previous := m.machines[id].descriptor; previous != nil && previous.GetHeartbeatOnly() != desc.GetHeartbeatOnly() {
		m.mu.Unlock()
		return nil, invalid("connection mode differs from machine binding")
	}
	m.machines[id].descriptor = desc
	if !desc.GetHeartbeatOnly() {
		m.machines[id].lastSeen = time.Now()
	}
	m.notify()
	m.mu.Unlock()

	capabilities := []string{"attach", "claim_recovery", "fencing"}
	if m.pollOnly {
		capabilities = []string{"poll_only"}
	}
	if desc.GetHeartbeatOnly() {
		capabilities = []string{"heartbeat_only", "sync_capability_bundle"}
	}
	m.logger.Info("machine registered", "machine_id", id, "runtimes", len(desc.GetRuntimes()))
	return connect.NewResponse(&pb.RegisterMachineResponse{
		MachineId: id, HeartbeatIntervalSeconds: 5, LeaseTtlSeconds: int32(leaseTTL.Seconds()),
		ServerCapabilities: capabilities,
	}), nil
}

func (m *minimalCP) Heartbeat(_ context.Context, req *connect.Request[pb.HeartbeatRequest]) (*connect.Response[pb.HeartbeatResponse], error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return connect.NewResponse(m.heartbeat(req.Msg.GetMachineId(), req.Msg)), nil
}

func (m *minimalCP) heartbeat(id string, req *pb.HeartbeatRequest) *pb.HeartbeatResponse {
	now := time.Now()
	resp := &pb.HeartbeatResponse{
		ServerTime: timestamppb.New(now), CapabilityBundleVersion: m.bundle.GetBundleVersion(),
	}
	peer := m.machines[id]
	if peer == nil {
		resp.ReRegisterRequired = true
		return resp
	}
	peer.lastSeen = now
	peer.capabilityBundleVersion = req.GetCapabilityBundleVersion()
	peer.activeRunCount = req.GetActiveRunCount()
	if req.GetRuntimes() != nil {
		desc := proto.CloneOf(peer.descriptor)
		desc.Runtimes = req.GetRuntimes()
		peer.descriptor = desc
	}
	if !peer.descriptor.GetHeartbeatOnly() {
		m.reconcile(id, req.GetHeldRunIds(), now)
	}
	return resp
}

func (m *minimalCP) reconcile(owner string, held []string, now time.Time) []string {
	var release []string
	for _, id := range held {
		r := m.runs[id]
		if !r.active(owner, now) {
			release = append(release, id)
			continue
		}
		r.confirm()
	}
	return release
}

func (m *minimalCP) ClaimRuns(ctx context.Context, req *connect.Request[pb.ClaimRunsRequest]) (*connect.Response[pb.ClaimRunsResponse], error) {
	id := req.Msg.GetMachineId()
	deadline := waitDeadline(req.Msg.GetWaitSeconds())
	for {
		m.mu.Lock()
		peer := m.machines[id]
		if peer == nil || peer.descriptor.GetHeartbeatOnly() {
			m.mu.Unlock()
			return nil, notFound("machine")
		}
		now := time.Now()
		peer.lastSeen = now
		m.expireLeases(now)
		resp := &pb.ClaimRunsResponse{ReleaseRunIds: m.reconcile(id, req.Msg.GetHeldRunIds(), now)}
		if peer.attached == nil {
			resp.Runs = m.assign(peer, nil, int(req.Msg.GetMaxClaims()), now)
		}
		changed := m.changed
		m.mu.Unlock()
		if len(resp.Runs)+len(resp.ReleaseRunIds) > 0 || req.Msg.GetMaxClaims() <= 0 {
			return connect.NewResponse(resp), nil
		}
		more, err := waitChange(ctx, changed, minTime(deadline, now.Add(pollRetry)))
		if err != nil {
			return nil, err
		}
		if !more && !time.Now().Before(deadline) {
			return connect.NewResponse(resp), nil
		}
	}
}

// A lost assignment can be replayed with the same epoch until the machine
// reports holding it. The daemon treats that assignment as idempotent.
func (m *minimalCP) assign(peer *machine, stream *attachment, limit int, now time.Time) []*pb.ClaimedRun {
	id := peer.descriptor.GetMachineId()
	capacity := max(1, int(peer.descriptor.GetMaxConcurrentRuns()))
	result := make([]*pb.ClaimedRun, 0)
	active := 0
	for _, r := range m.runOrder {
		if !r.active(id, now) {
			continue
		}
		active++
		retry := stream != r.assignedOn || (stream == nil && now.Sub(r.lastClaim) >= pollRetry)
		if len(result) < limit && !r.confirmed && retry {
			result = append(result, r.assignTo(id, stream, now))
		}
	}
	available := min(capacity-active, limit-len(result))
	for _, r := range m.runOrder {
		if available <= 0 {
			break
		}
		if r.local == nil && r.state == pb.RunState_RUN_STATE_QUEUED && (r.target == "" || r.target == id) &&
			slices.ContainsFunc(peer.descriptor.GetRuntimes(), func(d *pb.RuntimeDescriptor) bool {
				return d.GetRuntimeId() == r.spec.GetRuntimeId() && d.GetInstalled()
			}) {
			r.expires = now.Add(leaseTTL)
			r.state = pb.RunState_RUN_STATE_CLAIMED
			result = append(result, r.assignTo(id, stream, now))
			available--
		}
	}
	return result
}

func (r *runRecord) assignTo(id string, stream *attachment, now time.Time) *pb.ClaimedRun {
	r.owner, r.assignedOn, r.lastClaim = id, stream, now
	return &pb.ClaimedRun{Spec: r.spec, Lease: r.lease()}
}

func (r *runRecord) lease() *pb.LeaseRef {
	return &pb.LeaseRef{RunId: r.spec.GetRunId(), LeaseEpoch: r.epoch, ExpiresAt: timestamppb.New(r.expires)}
}

func (r *runRecord) active(owner string, now time.Time) bool {
	return r != nil && r.epoch > 0 && r.owner == owner && r.completion == nil && now.Before(r.expires)
}

func (r *runRecord) confirm() {
	r.confirmed = true
	if r.state == pb.RunState_RUN_STATE_CLAIMED {
		r.state = pb.RunState_RUN_STATE_RUNNING
	}
}

func (m *minimalCP) RenewLease(_ context.Context, req *connect.Request[pb.RenewLeaseRequest]) (*connect.Response[pb.RenewLeaseResponse], error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now()
	r := m.runs[req.Msg.GetRunId()]
	if !r.active(req.Msg.GetMachineId(), now) || r.epoch != req.Msg.GetLeaseEpoch() {
		return connect.NewResponse(&pb.RenewLeaseResponse{Fenced: true}), nil
	}
	r.confirm()
	r.expires = now.Add(leaseTTL)
	return connect.NewResponse(&pb.RenewLeaseResponse{Lease: r.lease()}), nil
}

func (m *minimalCP) expireLeases(now time.Time) {
	for _, r := range m.runOrder {
		if r.completion == nil && !r.expires.IsZero() && !now.Before(r.expires) {
			m.retire(r, pb.RunState_RUN_STATE_FAILED, pb.FailureCode_FAILURE_CODE_LEASE_EXPIRED, "lease expired")
		}
	}
}

func (m *minimalCP) retire(r *runRecord, state pb.RunState, failure pb.FailureCode, reason string) {
	r.epoch++
	r.expires = time.Time{}
	r.ended = true
	m.finish(r, &pb.CompleteRunRequest{
		RunId: r.spec.GetRunId(), LeaseEpoch: r.epoch, TerminalState: state,
		CleanupState: pb.CleanupState_CLEANUP_STATE_UNKNOWN, CompletedAt: timestamppb.Now(),
		Failure: &pb.FailureDetail{Code: failure, Message: reason},
	})
}

func invalid(message string) error {
	return connect.NewError(connect.CodeInvalidArgument, errors.New(message))
}

func notFound(resource string) error {
	return connect.NewError(connect.CodeNotFound, errors.New(resource+" not found"))
}

func waitDeadline(seconds int32) time.Time {
	return time.Now().Add(time.Duration(min(seconds, 30)) * time.Second)
}

func minTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

func waitChange(ctx context.Context, changed <-chan struct{}, deadline time.Time) (bool, error) {
	if !time.Now().Before(deadline) {
		return false, ctx.Err()
	}
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false, ctx.Err()
	case <-timer.C:
		return false, nil
	case <-changed:
		return true, nil
	}
}
