package core

import (
	"context"
	"errors"
	"fmt"
	"hash/maphash"
	"sync"
	"time"

	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
)

// Kernel is the plugin-agnostic, storage-agnostic, transport-agnostic execution
// micro-kernel. Every runtime, workspace, hook, and subscriber enters through spi.
type Kernel struct {
	runtimes   *spi.RuntimeRegistry
	workspaces *spi.WorkspaceRegistry
	store      spi.Store
	bus        spi.EventBus
	hooks      []spi.RecordHook

	mu          sync.RWMutex
	activeRuns  map[string]*activeRun
	pumps       map[*activeRun]struct{}
	subscribers map[string]map[chan *agentdv1.RecordEnvelope]struct{}

	admission sync.RWMutex
	stopping  bool
	wg        sync.WaitGroup
	lockSeed  maphash.Seed
	runLocks  [64]sync.Mutex
	cmdLocks  [64]sync.Mutex
}

type sessionHost struct {
	redactor *Redactor
	bus      spi.EventBus
}

func (h *sessionHost) RegisterSecret(secret string) {
	h.redactor.RegisterSecret(secret)
}

func (h *sessionHost) PublishEvent(ctx context.Context, ev spi.Event) {
	if h.bus != nil {
		h.bus.Publish(ctx, ev)
	}
}

// NewKernel constructs the micro-kernel from pure spi abstractions.
func NewKernel(
	runtimes *spi.RuntimeRegistry,
	workspaces *spi.WorkspaceRegistry,
	st spi.Store,
	bus spi.EventBus,
	extraHooks ...spi.RecordHook,
) *Kernel {
	hooks := make([]spi.RecordHook, 0, len(extraHooks))
	for _, h := range extraHooks {
		if h != nil {
			hooks = append(hooks, h)
		}
	}
	return &Kernel{
		lockSeed:    maphash.MakeSeed(),
		runtimes:    runtimes,
		workspaces:  workspaces,
		store:       st,
		bus:         bus,
		hooks:       hooks,
		activeRuns:  make(map[string]*activeRun),
		pumps:       make(map[*activeRun]struct{}),
		subscribers: make(map[string]map[chan *agentdv1.RecordEnvelope]struct{}),
	}
}

func (k *Kernel) Runtimes() *spi.RuntimeRegistry     { return k.runtimes }
func (k *Kernel) Workspaces() *spi.WorkspaceRegistry { return k.workspaces }

func (k *Kernel) ActiveRunCount() int {
	k.mu.RLock()
	defer k.mu.RUnlock()
	return len(k.activeRuns)
}

func (k *Kernel) HeldRunIDs(ctx context.Context) ([]string, error) {
	runs, err := k.store.ListLeasedRuns(ctx, 256)
	ids := make([]string, 0, len(runs))
	for _, run := range runs {
		ids = append(ids, run.RunID)
	}
	return ids, err
}

// StartRun dispatches workspace preparation and session startup purely via spi
// registries and tracks the background record pump in Kernel's WaitGroup.
func (k *Kernel) StartRun(ctx context.Context, spec *agentdv1.RunSpec, leaseEpoch int64) (*agentdv1.StartRunResponse, error) {
	if spec == nil {
		return nil, errors.New("run spec is required")
	}
	spec = proto.CloneOf(spec)
	if spec.GetRunId() == "" {
		spec.RunId = mustUUIDv7()
	}
	if spec.GetSessionId() == "" {
		spec.SessionId = mustUUIDv7()
	}

	k.admission.RLock()
	defer k.admission.RUnlock()
	if k.stopping {
		return nil, errors.New("kernel is shutting down")
	}

	lock := k.runLock(spec.GetRunId())
	for {
		lock.Lock()
		ar := k.activeRun(spec.GetRunId())
		if ar == nil || leaseEpoch <= ar.leaseEpoch {
			break
		}
		ar.requestStop(runStop{fenced: true, force: true})
		lock.Unlock()
		if err := waitForRun(ctx, ar); err != nil {
			return nil, err
		}
	}
	defer lock.Unlock()

	previous, err := k.store.GetRun(ctx, spec.GetRunId())
	if err != nil && !errors.Is(err, spi.ErrRunNotFound) {
		return nil, err
	}
	if err == nil && previous.LeaseEpoch >= leaseEpoch {
		if previous.LeaseEpoch != leaseEpoch {
			return nil, errors.New("run lease has been superseded")
		}
		return &agentdv1.StartRunResponse{
			RunId: previous.RunID, SessionId: previous.SessionID,
			StreamId: previous.StreamID, State: previous.State,
		}, nil
	}
	if err == nil {
		if err := k.fenceStoredRun(ctx, previous); err != nil {
			return nil, err
		}
	}
	return k.openRun(ctx, spec, leaseEpoch, previous.StreamID)
}

func (k *Kernel) openRun(ctx context.Context, spec *agentdv1.RunSpec, leaseEpoch int64, previousStream string) (*agentdv1.StartRunResponse, error) {
	drv, ok := k.runtimes.Get(spec.GetRuntimeId())
	if !ok {
		return nil, fmt.Errorf("runtime %q is not registered", spec.GetRuntimeId())
	}

	var workdir string
	if spec.GetWorkspace() != nil {
		provider, err := k.workspaces.Resolve(spec.GetWorkspace())
		if err != nil {
			return nil, fmt.Errorf("resolve workspace provider: %w", err)
		}
		prepared, err := provider.Prepare(ctx, spec.GetSessionId(), spec.GetWorkspace())
		if err != nil {
			return nil, fmt.Errorf("prepare workspace via %s: %w", provider.Name(), err)
		}
		workdir = prepared.Path
	}

	redactor := NewRedactor()
	for _, secretVal := range spec.GetRunCredentials() {
		redactor.RegisterSecret(secretVal)
	}
	for _, mcp := range spec.GetMcpServers() {
		redactor.RegisterSecret(mcp.GetBearerToken())
	}

	sess, err := drv.OpenSession(ctx, spi.OpenRequest{
		Spec:            spec,
		ResolvedWorkdir: workdir,
		Host:            &sessionHost{redactor: redactor, bus: k.bus},
	})
	if err != nil {
		return nil, err
	}

	streamID := sess.StreamID()
	if streamID == "" || streamID == previousStream {
		streamID = mustUUIDv7()
	}
	now := time.Now().UTC()
	if err := k.store.CreateEventStream(ctx, streamID, "", spec.GetRunId(), spec.GetSessionId()); err != nil {
		sess.Close(context.WithoutCancel(ctx), true)
		return nil, fmt.Errorf("create event stream: %w", err)
	}
	record := spi.RunRecord{
		RunID:               spec.GetRunId(),
		SessionID:           spec.GetSessionId(),
		RuntimeID:           spec.GetRuntimeId(),
		StreamID:            streamID,
		LeaseEpoch:          leaseEpoch,
		State:               agentdv1.RunState_RUN_STATE_RUNNING,
		NativeSessionHandle: sess.NativeSessionHandle(),
		Workdir:             workdir,
		StartedAt:           now,
		UpdatedAt:           now,
	}
	if err := k.store.UpsertRun(ctx, record); err != nil {
		sess.Close(context.WithoutCancel(ctx), true)
		return nil, fmt.Errorf("persist run: %w", err)
	}

	ar := &activeRun{
		runID: record.RunID, sessionID: record.SessionID, runtimeID: record.RuntimeID,
		streamID: streamID, leaseEpoch: leaseEpoch, record: record,
		session: sess, redactor: redactor, stop: make(chan struct{}), done: make(chan struct{}),
	}

	k.mu.Lock()
	k.activeRuns[spec.GetRunId()] = ar
	k.pumps[ar] = struct{}{}
	k.mu.Unlock()

	if k.bus != nil {
		k.bus.Publish(ctx, spi.Event{
			Kind:      spi.EventRunStarted,
			RunID:     ar.runID,
			SessionID: ar.sessionID,
			StreamID:  ar.streamID,
			RuntimeID: ar.runtimeID,
			State:     agentdv1.RunState_RUN_STATE_RUNNING,
		})
	}

	k.wg.Go(func() { k.consumeSession(ar) })

	return &agentdv1.StartRunResponse{
		RunId:     spec.GetRunId(),
		SessionId: spec.GetSessionId(),
		StreamId:  streamID,
		State:     agentdv1.RunState_RUN_STATE_RUNNING,
	}, nil
}

// GetRun fetches persisted run state and latest WAL sequence cursor.
func (k *Kernel) GetRun(ctx context.Context, runID string) (*agentdv1.GetRunResponse, error) {
	rec, err := k.store.GetRun(ctx, runID)
	if err != nil {
		return nil, err
	}
	latestSeq, _, err := k.store.GetStreamCursor(ctx, rec.StreamID)
	if err != nil {
		return nil, err
	}
	terminal, err := k.terminalEvent(ctx, rec, latestSeq)
	if err != nil {
		return nil, err
	}
	return &agentdv1.GetRunResponse{
		RunId:               rec.RunID,
		SessionId:           rec.SessionID,
		RuntimeId:           rec.RuntimeID,
		StreamId:            rec.StreamID,
		State:               rec.State,
		CleanupState:        rec.CleanupState,
		NativeSessionHandle: rec.NativeSessionHandle,
		LatestSeq:           latestSeq,
		Usage:               terminal.GetUsage(),
		Failure:             terminal.GetFailure(),
	}, nil
}

// Shutdown drains all tracked active runs cleanly before persistence closes.
func (k *Kernel) Shutdown(ctx context.Context) error {
	k.admission.Lock()
	k.stopping = true
	k.admission.Unlock()
	k.mu.RLock()
	runs := make([]*activeRun, 0, len(k.pumps))
	for ar := range k.pumps {
		runs = append(runs, ar)
	}
	k.mu.RUnlock()

	for _, ar := range runs {
		ar.requestStop(runStop{abort: true, cancelled: true, reason: "daemon shutting down"})
	}

	var err error
	for _, ar := range runs {
		err = errors.Join(err, waitForRun(ctx, ar))
		if ctx.Err() != nil {
			return err
		}
	}
	k.wg.Wait()
	return err
}

func mustUUIDv7() string {
	id, err := uuid.NewV7()
	if err != nil {
		return uuid.NewString()
	}
	return id.String()
}
