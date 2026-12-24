package cpkit

import (
	"context"
	"maps"
	"slices"
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func (k *Kit) RegisterMachine(ctx context.Context, req *connect.Request[pb.RegisterMachineRequest]) (*connect.Response[pb.RegisterMachineResponse], error) {
	desc := req.Msg.GetMachine()
	id := desc.GetMachineId()
	if err := k.authenticate(ctx, id, req.Header()); err != nil {
		return nil, err
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	machine := k.machines[id]
	machine.Descriptor, machine.LastSeen = proto.CloneOf(desc), time.Now()
	k.machines[id] = machine
	k.notifyLocked()
	caps := []string{"poll_only", "claim_recovery", "fencing", "sync_capability_bundle"}
	if desc.GetHeartbeatOnly() {
		caps = append(caps, "heartbeat_only")
	}
	return connect.NewResponse(&pb.RegisterMachineResponse{
		MachineId: id, HeartbeatIntervalSeconds: 5, LeaseTtlSeconds: int32(k.ttl.Seconds()),
		ServerCapabilities: caps,
	}), nil
}

func (k *Kit) Heartbeat(ctx context.Context, req *connect.Request[pb.HeartbeatRequest]) (*connect.Response[pb.HeartbeatResponse], error) {
	id := req.Msg.GetMachineId()
	if err := k.authenticate(ctx, id, req.Header()); err != nil {
		return nil, err
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	now := time.Now()
	res := &pb.HeartbeatResponse{ServerTime: timestamppb.New(now), CapabilityBundleVersion: k.bundleLocked(id).GetBundleVersion()}
	machine, ok := k.machines[id]
	if !ok {
		res.ReRegisterRequired = true
		return connect.NewResponse(res), nil
	}
	machine.LastSeen, machine.BundleVersion = now, req.Msg.GetCapabilityBundleVersion()
	machine.ActiveRunCount = max(0, req.Msg.GetActiveRunCount())
	if req.Msg.GetNodeResources() != nil {
		machine.NodeResources = proto.CloneOf(req.Msg.GetNodeResources())
	}
	changed := false
	if desc := machine.Descriptor; desc != nil {
		if runtimes := req.Msg.GetRuntimes(); runtimes != nil {
			if !slices.EqualFunc(desc.GetRuntimes(), runtimes, func(a, b *pb.RuntimeDescriptor) bool {
				return proto.Equal(a, b)
			}) {
				desc.Runtimes = cloneRuntimes(runtimes)
				changed = true
			}
		}
		if labels := req.Msg.GetLabels(); labels != nil {
			if !maps.Equal(desc.GetLabels(), labels) {
				desc.Labels = maps.Clone(labels)
				changed = true
			}
		}
	}
	if changed {
		k.notifyLocked()
	}
	k.machines[id] = machine
	k.reconcileLocked(id, req.Msg.GetHeldRunIds(), now)
	return connect.NewResponse(res), nil
}

func cloneRuntimes(runtimes []*pb.RuntimeDescriptor) []*pb.RuntimeDescriptor {
	out := make([]*pb.RuntimeDescriptor, len(runtimes))
	for i, desc := range runtimes {
		out[i] = proto.CloneOf(desc)
	}
	return out
}

func (k *Kit) SyncCapabilityBundle(ctx context.Context, req *connect.Request[pb.SyncCapabilityBundleRequest]) (*connect.Response[pb.SyncCapabilityBundleResponse], error) {
	id := req.Msg.GetMachineId()
	if err := k.authenticate(ctx, id, req.Header()); err != nil {
		return nil, err
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	bundle := k.bundleLocked(id)
	if bundle.GetBundleVersion() == req.Msg.GetCurrentVersion() {
		return connect.NewResponse(&pb.SyncCapabilityBundleResponse{}), nil
	}
	// The daemon replaces its cached bundle only with a nonempty version.
	if bundle == nil {
		return connect.NewResponse(&pb.SyncCapabilityBundleResponse{}), nil
	}
	return connect.NewResponse(&pb.SyncCapabilityBundleResponse{Changed: true, Bundle: proto.CloneOf(bundle)}), nil
}

func (k *Kit) ClaimRuns(ctx context.Context, req *connect.Request[pb.ClaimRunsRequest]) (*connect.Response[pb.ClaimRunsResponse], error) {
	id := req.Msg.GetMachineId()
	if err := k.authenticate(ctx, id, req.Header()); err != nil {
		return nil, err
	}
	deadline := pollDeadline(req.Msg.GetWaitSeconds())
	for {
		k.mu.Lock()
		machine, ok := k.machines[id]
		if !ok {
			k.mu.Unlock()
			return nil, missing("machine")
		}
		now := time.Now()
		res := &pb.ClaimRunsResponse{ReleaseRunIds: k.reconcileLocked(id, req.Msg.GetHeldRunIds(), now)}
		res.Runs = k.assignLocked(machine.Descriptor, int(req.Msg.GetMaxClaims()), now)
		changed := k.changed
		k.mu.Unlock()
		if len(res.Runs)+len(res.ReleaseRunIds) > 0 || req.Msg.GetMaxClaims() <= 0 || !now.Before(deadline) {
			return connect.NewResponse(res), nil
		}
		tick := now.Add(time.Second)
		if deadline.Before(tick) {
			tick = deadline
		}
		if err := waitChange(ctx, changed, tick); err != nil {
			return nil, err
		}
	}
}

func (k *Kit) assignLocked(machine *pb.MachineDescriptor, count int, now time.Time) []*pb.ClaimedRun {
	id := machine.GetMachineId()
	var claimed []*pb.ClaimedRun
	active := 0
	for _, r := range k.order {
		if r.machine != id {
			continue
		}
		k.expireLocked(r, now)
		if !r.active(id, now) {
			continue
		}
		active++
		if !r.confirmed && len(claimed) < count && now.Sub(r.claimedAt) >= time.Second {
			claimed = append(claimed, k.claimLocked(r, id, now))
		}
	}
	count = min(count-len(claimed), max(1, int(machine.GetMaxConcurrentRuns()))-active)
	for _, r := range k.order {
		if count <= 0 {
			break
		}
		if r.state != pb.RunState_RUN_STATE_QUEUED || (r.target != "" && r.target != id) {
			continue
		}
		if !slices.ContainsFunc(machine.GetRuntimes(), func(desc *pb.RuntimeDescriptor) bool {
			return desc.GetRuntimeId() == r.spec.GetRuntimeId() && desc.GetInstalled()
		}) {
			continue
		}
		r.state = pb.RunState_RUN_STATE_CLAIMED
		r.expires = now.Add(k.ttl)
		claimed = append(claimed, k.claimLocked(r, id, now))
		count--
	}
	return claimed
}

func (k *Kit) claimLocked(r *run, id string, now time.Time) *pb.ClaimedRun {
	r.machine, r.claimedAt = id, now
	k.notifyLocked()
	return &pb.ClaimedRun{Spec: proto.CloneOf(r.spec), Lease: k.lease(r)}
}

func (k *Kit) reconcileLocked(id string, held []string, now time.Time) []string {
	var release []string
	for _, runID := range held {
		r := k.runs[runID]
		if !r.active(id, now) {
			if r != nil && r.completion != nil && r.completion.GetMachineId() == id &&
				r.completion.GetFailure().GetCode() != pb.FailureCode_FAILURE_CODE_LEASE_EXPIRED {
				continue
			}
			release = append(release, runID)
			continue
		}
		k.confirmLocked(r)
	}
	return release
}

func (k *Kit) RenewLease(ctx context.Context, req *connect.Request[pb.RenewLeaseRequest]) (*connect.Response[pb.RenewLeaseResponse], error) {
	id := req.Msg.GetMachineId()
	if err := k.authenticate(ctx, id, req.Header()); err != nil {
		return nil, err
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	now := time.Now()
	r := k.runs[req.Msg.GetRunId()]
	if req.Msg.GetLeaseEpoch() != k.epoch || !r.active(id, now) {
		return connect.NewResponse(&pb.RenewLeaseResponse{Fenced: true}), nil
	}
	k.confirmLocked(r)
	r.expires = now.Add(k.ttl)
	k.notifyLocked()
	return connect.NewResponse(&pb.RenewLeaseResponse{Lease: k.lease(r)}), nil
}

func (k *Kit) lease(r *run) *pb.LeaseRef {
	return &pb.LeaseRef{RunId: r.spec.GetRunId(), LeaseEpoch: k.epoch, ExpiresAt: timestamppb.New(r.expires)}
}

func (r *run) active(machineID string, now time.Time) bool {
	return r != nil && r.machine == machineID && r.completion == nil && now.Before(r.expires)
}

func (r *run) accepts(machineID string, now time.Time) bool {
	return r.active(machineID, now) || (r != nil && r.completion.GetMachineId() == machineID)
}

func (k *Kit) confirmLocked(r *run) {
	r.confirmed = true
	if r.state == pb.RunState_RUN_STATE_CLAIMED {
		r.state = pb.RunState_RUN_STATE_RUNNING
		k.notifyLocked()
	}
}

func (k *Kit) expireLocked(r *run, now time.Time) {
	if r.completion == nil && !r.expires.IsZero() && !now.Before(r.expires) {
		r.walDone = true
		k.finishLocked(r, &pb.CompleteRunRequest{
			RunId: r.spec.GetRunId(), LeaseEpoch: k.epoch, CompletedAt: timestamppb.New(now),
			TerminalState: pb.RunState_RUN_STATE_FAILED, CleanupState: pb.CleanupState_CLEANUP_STATE_UNKNOWN,
			Failure: &pb.FailureDetail{Code: pb.FailureCode_FAILURE_CODE_LEASE_EXPIRED, Message: "machine lease expired"},
		})
	}
}
