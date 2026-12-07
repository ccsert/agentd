package core

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"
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
	subscribers map[string]map[chan *agentdv1.RecordEnvelope]struct{}

	wg sync.WaitGroup
}

type activeRun struct {
	runID      string
	sessionID  string
	runtimeID  string
	streamID   string
	leaseEpoch int64
	session    spi.RuntimeSession
	redactor   *Redactor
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
		runtimes:    runtimes,
		workspaces:  workspaces,
		store:       st,
		bus:         bus,
		hooks:       hooks,
		activeRuns:  make(map[string]*activeRun),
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
	return k.store.ListHeldRunIDs(ctx, 256)
}

// StartRun dispatches workspace preparation and session startup purely via spi
// registries and tracks the background record pump in Kernel's WaitGroup.
func (k *Kernel) StartRun(ctx context.Context, spec *agentdv1.RunSpec, leaseEpoch int64) (*agentdv1.StartRunResponse, error) {
	if spec == nil {
		return nil, errors.New("run spec is required")
	}
	if spec.GetRunId() == "" {
		spec.RunId = mustUUIDv7()
	}
	if spec.GetSessionId() == "" {
		spec.SessionId = mustUUIDv7()
	}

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
	if streamID == "" {
		streamID = mustUUIDv7()
	}
	now := time.Now().UTC()
	if err := k.store.CreateEventStream(ctx, streamID, "", spec.GetRunId(), spec.GetSessionId()); err != nil {
		sess.Close(ctx, true)
		return nil, fmt.Errorf("create event stream: %w", err)
	}
	if err := k.store.UpsertRun(ctx, spi.RunRecord{
		RunID:               spec.GetRunId(),
		SessionID:           spec.GetSessionId(),
		RuntimeID:           spec.GetRuntimeId(),
		StreamID:            streamID,
		LeaseEpoch:          leaseEpoch,
		State:               agentdv1.RunState_RUN_STATE_RUNNING,
		CleanupState:        agentdv1.CleanupState_CLEANUP_STATE_UNSPECIFIED,
		NativeSessionHandle: sess.NativeSessionHandle(),
		Workdir:             workdir,
		StartedAt:           now,
		UpdatedAt:           now,
	}); err != nil {
		sess.Close(ctx, true)
		return nil, fmt.Errorf("persist run: %w", err)
	}

	ar := &activeRun{
		runID:      spec.GetRunId(),
		sessionID:  spec.GetSessionId(),
		runtimeID:  spec.GetRuntimeId(),
		streamID:   streamID,
		leaseEpoch: leaseEpoch,
		session:    sess,
		redactor:   redactor,
	}

	k.mu.Lock()
	k.activeRuns[spec.GetRunId()] = ar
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

	k.wg.Add(1)
	go k.consumeSession(ar)

	return &agentdv1.StartRunResponse{
		RunId:     spec.GetRunId(),
		SessionId: spec.GetSessionId(),
		StreamId:  streamID,
		State:     agentdv1.RunState_RUN_STATE_RUNNING,
	}, nil
}

// DeliverInput executes explicit delivery modes with durable command_id dedup.
func (k *Kernel) DeliverInput(ctx context.Context, runID, commandID string, sender *agentdv1.ActorRef, input *agentdv1.DeliverInputCommand) (*agentdv1.CommandResult, error) {
	if commandID != "" {
		if prev, ok, err := k.store.GetCommandResult(ctx, commandID); err == nil && ok {
			return prev, nil
		}
	}

	k.mu.RLock()
	ar, ok := k.activeRuns[runID]
	k.mu.RUnlock()
	if !ok {
		return &agentdv1.CommandResult{
			CommandId:      commandID,
			RunId:          runID,
			Accepted:       false,
			DeliveryStatus: agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_NO_ACTIVE_TURN,
			Failure: &agentdv1.FailureDetail{
				Code:    agentdv1.FailureCode_FAILURE_CODE_INTERNAL,
				Message: "run is not currently active on this daemon",
			},
			ProcessedAt: timestamppb.Now(),
		}, nil
	}

	res, err := ar.session.Deliver(ctx, commandID, sender, input)
	if err != nil {
		return nil, err
	}
	if commandID != "" && res != nil {
		_ = k.store.SaveCommandResult(ctx, res)
	}
	if k.bus != nil && res != nil {
		k.bus.Publish(ctx, spi.Event{
			Kind:      spi.EventCommandAcked,
			RunID:     ar.runID,
			SessionID: ar.sessionID,
			StreamID:  ar.streamID,
			RuntimeID: ar.runtimeID,
		})
	}
	return res, nil
}

// AbortRun aborts the active turn for a run with command_id idempotency.
func (k *Kernel) AbortRun(ctx context.Context, runID, commandID, reason string) (*agentdv1.CommandResult, error) {
	if commandID != "" {
		if prev, ok, err := k.store.GetCommandResult(ctx, commandID); err == nil && ok {
			return prev, nil
		}
	}
	k.mu.RLock()
	ar, ok := k.activeRuns[runID]
	k.mu.RUnlock()
	if !ok {
		return &agentdv1.CommandResult{
			CommandId:   commandID,
			RunId:       runID,
			Accepted:    false,
			ProcessedAt: timestamppb.Now(),
		}, nil
	}
	err := ar.session.Abort(ctx, reason)
	res := &agentdv1.CommandResult{
		CommandId:   commandID,
		RunId:       runID,
		Accepted:    err == nil,
		ProcessedAt: timestamppb.Now(),
	}
	if err != nil {
		res.Failure = &agentdv1.FailureDetail{
			Code:    agentdv1.FailureCode_FAILURE_CODE_INTERNAL,
			Message: err.Error(),
		}
	}
	if commandID != "" {
		_ = k.store.SaveCommandResult(ctx, res)
	}
	return res, nil
}

// GetRun fetches persisted run state and latest WAL sequence cursor.
func (k *Kernel) GetRun(ctx context.Context, runID string) (*agentdv1.GetRunResponse, error) {
	rec, err := k.store.GetRun(ctx, runID)
	if err != nil {
		return nil, err
	}
	latestSeq, _, _ := k.store.GetStreamCursor(ctx, rec.StreamID)
	return &agentdv1.GetRunResponse{
		RunId:               rec.RunID,
		SessionId:           rec.SessionID,
		RuntimeId:           rec.RuntimeID,
		StreamId:            rec.StreamID,
		State:               rec.State,
		CleanupState:        rec.CleanupState,
		NativeSessionHandle: rec.NativeSessionHandle,
		LatestSeq:           latestSeq,
	}, nil
}

// Shutdown drains all tracked active runs cleanly before persistence closes.
func (k *Kernel) Shutdown(ctx context.Context) error {
	k.mu.RLock()
	runs := make([]*activeRun, 0, len(k.activeRuns))
	for _, ar := range k.activeRuns {
		runs = append(runs, ar)
	}
	k.mu.RUnlock()

	for _, ar := range runs {
		_ = ar.session.Abort(ctx, "daemon shutting down")
	}

	done := make(chan struct{})
	go func() {
		k.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func mustUUIDv7() string {
	id, err := uuid.NewV7()
	if err != nil {
		return uuid.NewString()
	}
	return id.String()
}
