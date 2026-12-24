// Package cpkit embeds a polling-based agentd control plane in a Go service.
package cpkit

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
)

// MachineAuthorizer validates the Authorization header against the machine ID
// carried by the RPC. The caller supplies machine-scoped credentials.
type MachineAuthorizer func(ctx context.Context, machineID, authorization string) bool

type Config struct {
	Authorize MachineAuthorizer
	LeaseTTL  time.Duration // Whole seconds, 5 to 300. Defaults to 30.
}

// Kit keeps protocol state in memory. Callers own durable storage and the HTTP
// listener. A restarted Kit has a new lease epoch and fences old writes.
type Kit struct {
	agentdv1connect.UnimplementedControlPlaneServiceHandler
	mu        sync.Mutex
	authorize MachineAuthorizer
	ttl       time.Duration
	epoch     int64
	changed   chan struct{}
	machines  map[string]Machine
	runs      map[string]*run
	order     []*run
	streams   map[string]*stream
	bundles   map[string]*pb.CapabilityBundle
}

type Machine struct {
	Descriptor     *pb.MachineDescriptor
	LastSeen       time.Time
	BundleVersion  string
	ActiveRunCount int32
	NodeResources  *pb.NodeResources
}

type Run struct {
	ID, MachineID    string
	RuntimeID, Model string
	State            pb.RunState
	Pending          []*pb.InteractionRequest
	Completion       *pb.CompleteRunRequest
	// CompletionReady is true once WatchRun can deliver OnComplete.
	CompletionReady bool
}

type run struct {
	spec         *pb.RunSpec
	target       string
	machine      string
	state        pb.RunState
	expires      time.Time
	claimedAt    time.Time
	confirmed    bool
	completion   *pb.CompleteRunRequest
	walDone      bool
	streams      map[string]*stream
	interactions map[interactionKey]*pb.InteractionRequest
	events       []*pb.RecordEnvelope
	commands     map[string]*command
	commandOrder []*command
}

func New(cfg Config) (*Kit, error) {
	if cfg.Authorize == nil {
		return nil, errors.New("a machine authorizer is required")
	}
	if cfg.LeaseTTL == 0 {
		cfg.LeaseTTL = 30 * time.Second
	}
	if cfg.LeaseTTL < 5*time.Second || cfg.LeaseTTL > 300*time.Second || cfg.LeaseTTL%time.Second != 0 {
		return nil, errors.New("lease TTL must be a whole number of seconds between 5 and 300")
	}
	return &Kit{
		authorize: cfg.Authorize, ttl: cfg.LeaseTTL, epoch: time.Now().UnixNano(),
		changed: make(chan struct{}), machines: make(map[string]Machine), runs: make(map[string]*run),
		streams: make(map[string]*stream), bundles: make(map[string]*pb.CapabilityBundle),
	}, nil
}

func (k *Kit) Handler(opts ...connect.HandlerOption) (string, http.Handler) {
	return agentdv1connect.NewControlPlaneServiceHandler(k, opts...)
}

// SetBundle selects a versioned bundle for a machine. An empty machine ID
// supplies the default. A nil bundle removes the override.
func (k *Kit) SetBundle(machineID string, bundle *pb.CapabilityBundle) error {
	if bundle != nil && bundle.GetBundleVersion() == "" {
		return invalid("bundle_version is required")
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	if bundle == nil {
		delete(k.bundles, machineID)
	} else {
		for _, current := range k.bundles {
			if current.GetBundleVersion() == bundle.GetBundleVersion() && !proto.Equal(current, bundle) {
				return invalid("bundle content changed without a new version")
			}
		}
		k.bundles[machineID] = proto.CloneOf(bundle)
	}
	return nil
}

// Bundle returns a deep copy of the effective capability bundle for a machine,
// falling back to the default bundle ("") when no override exists. It returns
// nil when neither is set.
func (k *Kit) Bundle(machineID string) *pb.CapabilityBundle {
	k.mu.Lock()
	defer k.mu.Unlock()
	return proto.CloneOf(k.bundleLocked(machineID))
}

func (k *Kit) bundleLocked(machineID string) *pb.CapabilityBundle {
	if bundle := k.bundles[machineID]; bundle != nil {
		return bundle
	}
	return k.bundles[""]
}

func (m Machine) Online(now time.Time, staleAfter time.Duration) bool {
	if m.LastSeen.IsZero() || staleAfter <= 0 {
		return false
	}
	return now.Sub(m.LastSeen) <= staleAfter
}

func (k *Kit) Machine(machineID string) (Machine, bool) {
	k.mu.Lock()
	defer k.mu.Unlock()
	machine, ok := k.machines[machineID]
	machine.Descriptor = proto.CloneOf(machine.Descriptor)
	machine.NodeResources = proto.CloneOf(machine.NodeResources)
	return machine, ok
}

// Machines returns deep-cloned snapshots sorted deterministically by machine ID.
func (k *Kit) Machines() []Machine {
	k.mu.Lock()
	defer k.mu.Unlock()
	type entry struct {
		id      string
		key     string
		machine Machine
	}
	entries := make([]entry, 0, len(k.machines))
	for key, m := range k.machines {
		id := m.Descriptor.GetMachineId()
		if id == "" {
			id = key
		}
		m.Descriptor = proto.CloneOf(m.Descriptor)
		m.NodeResources = proto.CloneOf(m.NodeResources)
		entries = append(entries, entry{id: id, key: key, machine: m})
	}
	slices.SortFunc(entries, func(a, b entry) int {
		if cmp := strings.Compare(a.id, b.id); cmp != 0 {
			return cmp
		}
		return strings.Compare(a.key, b.key)
	})
	out := make([]Machine, len(entries))
	for i, e := range entries {
		out[i] = e.machine
	}
	return out
}

// ListRuns returns cloned Run snapshots in creation order.
func (k *Kit) ListRuns() []Run {
	k.mu.Lock()
	defer k.mu.Unlock()
	now := time.Now()
	out := make([]Run, 0, len(k.order))
	for _, r := range k.order {
		k.expireLocked(r, now)
		out = append(out, k.snapshotLocked(r))
	}
	return out
}

func (k *Kit) snapshotLocked(r *run) Run {
	result := Run{
		ID: r.spec.GetRunId(), MachineID: r.machine, RuntimeID: r.spec.GetRuntimeId(), Model: r.spec.GetModel(),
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
	return result
}

// StartRun queues a Run for a compatible machine. Retrying the same explicit
// run ID with the same spec and target returns the existing ID.
func (k *Kit) StartRun(spec *pb.RunSpec, targetMachineID string) (string, error) {
	if spec.GetRuntimeId() == "" {
		return "", invalid("runtime_id is required")
	}
	spec = proto.CloneOf(spec)
	if spec.RunId == "" {
		spec.RunId = uuid.NewString()
	}
	if spec.SessionId == "" {
		spec.SessionId = spec.RunId
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	if prior := k.runs[spec.RunId]; prior != nil {
		if prior.target == targetMachineID && proto.Equal(prior.spec, spec) {
			return spec.RunId, nil
		}
		return "", connect.NewError(connect.CodeAlreadyExists, errors.New("run ID already exists"))
	}
	r := &run{
		spec: spec, target: targetMachineID, state: pb.RunState_RUN_STATE_QUEUED,
		streams: make(map[string]*stream), interactions: make(map[interactionKey]*pb.InteractionRequest),
		commands: make(map[string]*command),
	}
	k.runs[spec.RunId] = r
	k.order = append(k.order, r)
	k.notifyLocked()
	return spec.RunId, nil
}

func (k *Kit) notifyLocked() {
	close(k.changed)
	k.changed = make(chan struct{})
}

func (k *Kit) authenticate(ctx context.Context, id string, headers http.Header) error {
	if id == "" || !k.authorize(ctx, id, headers.Get("Authorization")) {
		return connect.NewError(connect.CodeUnauthenticated, errors.New("machine authentication failed"))
	}
	return nil
}

func invalid(msg string) error {
	return connect.NewError(connect.CodeInvalidArgument, errors.New(msg))
}

func missing(entity string) error {
	return connect.NewError(connect.CodeNotFound, errors.New(entity+" not found"))
}

func pollDeadline(seconds int32) time.Time {
	return time.Now().Add(time.Duration(min(seconds, 30)) * time.Second)
}

func waitChange(ctx context.Context, changed <-chan struct{}, deadline time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if deadline.IsZero() {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-changed:
			return nil
		}
	}
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-changed:
		return nil
	case <-timer.C:
		return nil
	}
}
