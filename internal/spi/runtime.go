package spi

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// OpenRequest carries the normalized run spec, resolved workspace, and kernel
// HostRuntime surface handed to a RuntimeDriver when opening a session.
type OpenRequest struct {
	Spec            *agentdv1.RunSpec
	ResolvedWorkdir string
	ScratchDir      string
	SessionStoreDir string
	Host            HostRuntime
	Sandbox         SandboxExecutor
	// The kernel owns timed denials. Drivers must still enforce any earlier native deadline.
	HostManagesInteractionDeadlines bool
	Skills                          *MaterializedSkills
}

// HostRuntime is the narrow capability surface exposed by the micro-kernel to
// runtime plugins. Plugins never touch SQLite, transport, or other plugins.
type HostRuntime interface {
	RegisterSecret(secret string)
	PublishEvent(ctx context.Context, ev Event)
}

// InteractionKindSecret marks a human-only input. Never send it to an automatic answer hook.
const InteractionKindSecret = "secret"

// RuntimeSession represents one live, isolated agent execution session producing
// a lossless single-stream of RecordEnvelope items.
type RuntimeSession interface {
	StreamID() string
	NativeSessionHandle() string
	EffectiveCapabilities() *agentdv1.RuntimeCapabilities
	Events() <-chan *agentdv1.RecordEnvelope
	Deliver(ctx context.Context, commandID string, sender *agentdv1.ActorRef, cmd *agentdv1.DeliverInputCommand) (*agentdv1.CommandResult, error)
	Abort(ctx context.Context, reason string) error
	Withdraw(ctx context.Context, inputID string) error
	AnswerInteraction(ctx context.Context, cmd *agentdv1.AnswerInteractionCommand) error
	Close(ctx context.Context, force bool) agentdv1.CleanupState
}

// TurnInterruptSession interrupts only the named root turn. An already
// completed turn is a no-op. Queued inputs must survive the interruption.
type TurnInterruptSession interface {
	InterruptTurn(ctx context.Context, turnID string) error
}

// QueueReportingSession is implemented by sessions whose Abort also drops
// queued turns. The count excludes the active turn and includes turns already
// removed even if interrupting the active turn subsequently fails.
type QueueReportingSession interface {
	AbortWithQueueReport(ctx context.Context, reason string) (dropped int, err error)
}

// CompactingSession is optionally implemented by RuntimeSessions that support
// native conversation compaction.
type CompactingSession interface {
	Compact(ctx context.Context, commandID, instructions string) (*agentdv1.CommandResult, error)
}

// RuntimeDriver is the micro-kernel SPI implemented identically by built-in Go
// protocol families (codex, claude, acp), zero-code YAML ACP manifests, and
// polyglot out-of-process gRPC plugins (hashicorp/go-plugin).
type RuntimeDriver interface {
	ID() string
	Family() agentdv1.ProtocolFamily
	Source() string // "builtin", "manifest", "plugin"
	Probe(ctx context.Context, level agentdv1.ProbeLevel) (*agentdv1.RuntimeDescriptor, error)
	OpenSession(ctx context.Context, req OpenRequest) (RuntimeSession, error)
}

// SessionLister is optionally implemented by RuntimeDrivers that can list
// existing native sessions stored by the underlying CLI.
type SessionLister interface {
	ListSessions(ctx context.Context, workdir string, limit int, cursor string) ([]*agentdv1.RuntimeSessionInfo, string, error)
}

// RuntimeRegistry is the dynamic runtime dispatch table owned by the micro-kernel.
const (
	runtimeProbeParallelism    = 3
	runtimeProbeBudget         = 40 * time.Second
	runtimeHeartbeatBudget     = 15 * time.Second
	runtimeProbeCleanupReserve = time.Second
)

type RuntimeRegistry struct {
	mu         sync.RWMutex
	drivers    map[string]RuntimeDriver
	probeSlots chan struct{}
	localSlots chan struct{}
	cache      map[probeKey]probeEntry
	generation uint64
}

func NewRuntimeRegistry() *RuntimeRegistry {
	return &RuntimeRegistry{
		drivers:    make(map[string]RuntimeDriver),
		probeSlots: make(chan struct{}, runtimeProbeParallelism),
		localSlots: make(chan struct{}, runtimeProbeParallelism),
		cache:      make(map[probeKey]probeEntry),
	}
}

func (r *RuntimeRegistry) Register(d RuntimeDriver) error {
	return r.register(d, false)
}

func (r *RuntimeRegistry) Upsert(d RuntimeDriver) error {
	return r.register(d, true)
}

func (r *RuntimeRegistry) Unregister(runtimeID string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	_, exists := r.drivers[runtimeID]
	delete(r.drivers, runtimeID)
	r.invalidateProbes(runtimeID)
	return exists
}

func (r *RuntimeRegistry) register(d RuntimeDriver, replace bool) error {
	if d == nil || d.ID() == "" {
		return fmt.Errorf("runtime driver and non-empty ID are required")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.drivers[d.ID()]; exists && !replace {
		return fmt.Errorf("duplicate runtime driver ID %q", d.ID())
	}
	r.drivers[d.ID()] = d
	r.invalidateProbes(d.ID())
	return nil
}

func (r *RuntimeRegistry) MustRegister(d RuntimeDriver) {
	if err := r.Register(d); err != nil {
		panic(err)
	}
}

func (r *RuntimeRegistry) Get(runtimeID string) (RuntimeDriver, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	d, ok := r.drivers[runtimeID]
	return d, ok
}

func (r *RuntimeRegistry) IDs() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	ids := make([]string, 0, len(r.drivers))
	for id := range r.drivers {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

func (r *RuntimeRegistry) ProbeAll(ctx context.Context, level agentdv1.ProbeLevel, filterIDs []string) ([]*agentdv1.RuntimeDescriptor, error) {
	return r.probeAll(ctx, level, filterIDs, runtimeProbeBudget)
}

// ProbeHeartbeat shares the registry's slots with manual probes. Start the
// driver's clock when a slot opens and leave time for subprocess cleanup.
func (r *RuntimeRegistry) ProbeHeartbeat(ctx context.Context, level agentdv1.ProbeLevel, id string) (*agentdv1.RuntimeDescriptor, error) {
	rows, err := r.probeAll(ctx, level, []string{id}, runtimeHeartbeatBudget-runtimeProbeCleanupReserve)
	if err != nil || len(rows) == 0 {
		return nil, err
	}
	return rows[0], nil
}

func (r *RuntimeRegistry) probeAll(ctx context.Context, level agentdv1.ProbeLevel, filterIDs []string, budget time.Duration) ([]*agentdv1.RuntimeDescriptor, error) {
	return r.runProbes(ctx, level, filterIDs, budget, 0, nil)
}

func probeDriver(ctx context.Context, id string, d RuntimeDriver, level agentdv1.ProbeLevel) *agentdv1.RuntimeDescriptor {
	desc, err := d.Probe(ctx, level)
	if err == nil && desc == nil {
		err = fmt.Errorf("runtime probe returned no descriptor")
	}
	if err != nil {
		desc = &agentdv1.RuntimeDescriptor{
			RuntimeId:      id,
			DisplayName:    id,
			ProtocolFamily: d.Family(),
			Source:         d.Source(),
			AuthState:      agentdv1.RuntimeAuthState_RUNTIME_AUTH_STATE_PROBE_FAILED,
			ProbeError:     err.Error(),
		}
	} else {
		// Drivers can share descriptors across concurrent probes.
		desc = proto.CloneOf(desc)
	}
	if desc.ProbedAt == nil {
		desc.ProbedAt = timestamppb.Now()
	}
	if desc.AuthState == agentdv1.RuntimeAuthState_RUNTIME_AUTH_STATE_UNSPECIFIED {
		switch {
		case level == agentdv1.ProbeLevel_PROBE_LEVEL_LOCAL || !desc.GetInstalled():
			desc.AuthState = agentdv1.RuntimeAuthState_RUNTIME_AUTH_STATE_NOT_PROBED
		case desc.GetAuthenticated():
			desc.AuthState = agentdv1.RuntimeAuthState_RUNTIME_AUTH_STATE_AUTHENTICATED
		case ctx.Err() != nil:
			desc.AuthState = agentdv1.RuntimeAuthState_RUNTIME_AUTH_STATE_PROBE_FAILED
		default:
			desc.AuthState = agentdv1.RuntimeAuthState_RUNTIME_AUTH_STATE_UNAUTHENTICATED
		}
	}
	if err == nil && ctx.Err() == nil && level == agentdv1.ProbeLevel_PROBE_LEVEL_LOCAL && CatalogOnly(ctx) && validLocalCatalogPreview(desc) {
		return desc
	}
	normalizeCatalog(desc, level, err, ctx.Err())
	return desc
}

// ErrWarmUnavailable means the parked process cannot accept input and no
// input was sent. The kernel may safely launch a replacement.
var ErrWarmUnavailable = errors.New("parked runtime session is unavailable")

// WarmRuntimeDriver opts a driver in to keeping successful sessions open.
type WarmRuntimeDriver interface {
	RuntimeDriver
	SupportsWarmReuse() bool
}

// WarmRuntimeSession deliberately separates record streams at the turn
// boundary. ParkForReuse seals Events and leaves the process idle. ResumeWarm
// attaches a fresh Events stream and may accept the new Run's first input.
type WarmRuntimeSession interface {
	RuntimeSession
	ParkForReuse() bool
	ResumeWarm(ctx context.Context, req OpenRequest) error
}

// WarmMCPBridge holds loopback tool endpoints for one native session. Revoke
// must disable upstream access and cancel in-flight calls before returning.
type WarmMCPBridge interface {
	Servers() []*agentdv1.McpServerSpec
	Activate(ctx context.Context, servers []*agentdv1.McpServerSpec) error
	Revoke()
	Close(ctx context.Context) error
}

type WarmMCPBridgeFactory func(ctx context.Context, servers []*agentdv1.McpServerSpec) (WarmMCPBridge, error)

// EffortSession changes the effort for subsequent turns of an idle session.
// The driver reports the observed value, never just an echo of the request.
type EffortSession interface {
	SetReasoningEffort(ctx context.Context, level string) (*agentdv1.CommandResult, error)
}

// ModelInputSession delivers a WHEN_IDLE input with an explicit turn model
// selection on an existing idle local session without restarting the CLI.
// Drivers must reject with DELIVERY_STATUS_REJECTED_UNSUPPORTED before sending
// input when the request cannot be honored; failures after any attempt to send
// must not report unsupported.
type ModelInputSession interface {
	DeliverModelInput(ctx context.Context, commandID string, sender *agentdv1.ActorRef, input *agentdv1.DeliverInputCommand, turnModel *agentdv1.TurnModelOptions) (*agentdv1.CommandResult, error)
}
