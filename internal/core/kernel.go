package core

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/maphash"
	"sync"
	"time"

	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Kernel is the plugin-agnostic, storage-agnostic, transport-agnostic execution
// micro-kernel. Every runtime, workspace, hook, and subscriber enters through spi.
type Kernel struct {
	agentBroker    spi.AgentBrokerFactory
	localEndpoint  string
	scopedTokens   map[string]scopedRunToken
	runtimes       *spi.RuntimeRegistry
	workspaces     *spi.WorkspaceRegistry
	store          spi.Store
	bus            spi.EventBus
	hooks          []spi.RecordHook
	lifecycleHooks []spi.LifecycleHook

	mu          sync.RWMutex
	activeRuns  map[string]*activeRun
	openingRuns map[string]agentdv1.RunOrigin
	pumps       map[*activeRun]struct{}
	subscribers map[string]map[chan *agentdv1.RecordEnvelope]struct{}

	admission sync.RWMutex
	stopping  bool
	wg        sync.WaitGroup
	lockSeed  maphash.Seed
	runLocks  [64]sync.Mutex
	cmdLocks  [64]sync.Mutex
	hybrid    hybridConfiguration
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
		openingRuns: make(map[string]agentdv1.RunOrigin),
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
	if leaseEpoch < 0 {
		return nil, errors.New("lease epoch must be non-negative")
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
	origin := originForEpoch(leaseEpoch)
	prepareWorkspace := spec.GetWorkspace() != nil

	var redactor *Redactor
	var policy HybridPolicy
	var bundle *agentdv1.CapabilityBundle
	admit := func() error {
		policy, bundle = k.hybridSnapshot()
		if err := k.mergeRunCapabilities(ctx, spec, origin, policy, bundle); err != nil {
			return err
		}
		redactor = newRunRedactor(spec)
		return k.beforeStartRun(ctx, spec, origin, policy, bundle, redactor)
	}
	lock := k.runLock(spec.GetRunId())
	for {
		lock.Lock()
		ar := k.activeRun(spec.GetRunId())
		if ar == nil || leaseEpoch <= ar.leaseEpoch {
			break
		}
		if ar.origin == originLocal {
			lock.Unlock()
			return nil, policyRejected("remote dispatch cannot replace a local run")
		}
		if redactor == nil {
			if err := admit(); err != nil {
				lock.Unlock()
				return nil, err
			}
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
	// A local fork must create a new run, even if a supplied ID collides
	// with an existing local run eligible for the usual StartRun replay.
	if err == nil && leaseEpoch == 0 && spec.GetForkSession() {
		return nil, ErrForkRunIDInUse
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
	if err == nil && previous.LeaseEpoch == 0 {
		return nil, policyRejected("remote dispatch cannot replace a local run")
	}
	if redactor == nil {
		if err := admit(); err != nil {
			return nil, err
		}
	}
	if err := k.reserveRun(spec.GetRunId(), origin, policy); err != nil {
		return nil, err
	}
	defer func() {
		k.mu.Lock()
		delete(k.openingRuns, spec.GetRunId())
		k.mu.Unlock()
	}()
	if err == nil {
		if err := k.fenceStoredRun(ctx, previous); err != nil {
			return nil, err
		}
	}
	return k.openRun(ctx, spec, leaseEpoch, previous.StreamID, policy, bundle.GetPolicy(), redactor, prepareWorkspace)
}

func (k *Kernel) openRun(ctx context.Context, spec *agentdv1.RunSpec, leaseEpoch int64, previousStream string, policy HybridPolicy, guard *agentdv1.PolicyGuardrails, redactor *Redactor, prepareWorkspace bool) (*agentdv1.StartRunResponse, error) {
	drv, ok := k.runtimes.Get(spec.GetRuntimeId())
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrRuntimeNotRegistered, spec.GetRuntimeId())
	}
	var prepared spi.PreparedWorkspace
	ownsWorkspace := false
	var provider spi.WorkspaceProvider
	if prepareWorkspace {
		if k.workspaces == nil {
			return nil, errors.New("workspace registry is unavailable")
		}
		var err error
		provider, err = k.workspaces.Resolve(spec.GetWorkspace())
		if err != nil {
			return nil, fmt.Errorf("resolve workspace provider: %w", err)
		}
		spec.Workspace.Mode = provider.Mode()
		if err := checkWorkspacePolicy(spec.GetWorkspace(), originForEpoch(leaseEpoch), policy, guard); err != nil {
			return nil, err
		}
		prepared, err = provider.Prepare(ctx, spec.GetSessionId(), spec.GetWorkspace())
		if err != nil {
			return nil, fmt.Errorf("prepare workspace via %s: %w", provider.Name(), err)
		}
		if prepared.Driver == "" {
			prepared.Driver = spec.GetWorkspace().GetPluginDriver()
		}
		ownsWorkspace = true
		defer func() {
			if ownsWorkspace {
				cleanupWorkspace(ctx, provider, spec.GetSessionId(), prepared)
			}
		}()
		if err := k.afterWorkspacePrepare(ctx, spec, prepared, originForEpoch(leaseEpoch), redactor); err != nil {
			return nil, err
		}
	}

	scopeToken, broker, err := k.openAgentScope(ctx, spec, redactor)
	ownsScope := true
	defer func() {
		if ownsScope {
			k.closeAgentScope(scopeToken, broker)
		}
	}()
	if err != nil {
		return nil, scrubAgentOpenError(redactor, err)
	}

	sess, err := drv.OpenSession(ctx, spi.OpenRequest{
		Spec:            spec,
		ResolvedWorkdir: prepared.Path,
		Host:            &sessionHost{redactor: redactor, bus: k.bus},
	})
	if err != nil {
		return nil, scrubAgentOpenError(redactor, err)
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
		Workdir:             prepared.Path,
		StartedAt:           now,
		UpdatedAt:           now,
	}
	if err := k.store.UpsertRun(ctx, record); err != nil {
		sess.Close(context.WithoutCancel(ctx), true)
		return nil, fmt.Errorf("persist run: %w", err)
	}
	meta := spi.RunHybridMeta{
		RunID: record.RunID, WorkspaceGroup: spec.GetWorkspaceGroup(), AgentVisibility: spec.GetAgentVisibility(), Origin: originForEpoch(leaseEpoch),
		CollaborationMode: spec.GetCollaborationMode(), LocalSyncMode: spec.GetLocalSyncMode(),
		Model:          scrub(redactor, spec.GetModel()),
		CorrelationRef: scrubLabels(redactor, spec.GetCorrelationRef(), false),
		Metadata:       scrubLabels(redactor, spec.GetMetadata(), false),
	}
	if prepareWorkspace {
		meta.WorkspaceSummary = workspaceSummary(spec.GetWorkspace(), prepared, redactor)
	}
	if err := k.store.UpsertRunHybridMeta(ctx, meta); err != nil {
		cleanup := sess.Close(context.WithoutCancel(ctx), true)
		report := &agentdv1.CompleteRunRequest{
			TerminalState: agentdv1.RunState_RUN_STATE_FAILED, CleanupState: cleanup,
			NativeSessionHandle: record.NativeSessionHandle, CompletedAt: timestamppb.Now(),
			Failure: &agentdv1.FailureDetail{
				Code: agentdv1.FailureCode_FAILURE_CODE_INTERNAL, Message: "failed to persist run hybrid metadata",
			},
		}
		persistCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_, finishErr := k.persistTerminal(persistCtx, record, report, 0, false, nil)
		return nil, errors.Join(fmt.Errorf("persist run hybrid metadata: %w", err), finishErr)
	}

	ar := &activeRun{
		scopeToken: scopeToken, broker: broker,
		runID: record.RunID, sessionID: record.SessionID, runtimeID: record.RuntimeID,
		streamID: streamID, leaseEpoch: leaseEpoch, origin: meta.Origin, record: record,
		session: sess, workspace: provider, prepared: prepared, hookContext: runHookContext(spec, meta.Origin), redactor: redactor, stop: make(chan struct{}), done: make(chan struct{}),
	}
	ar.hookContext.StreamId = streamID
	if duration := spec.GetMaxDurationSeconds(); duration > 0 {
		ar.deadline = now.Add(time.Duration(duration) * time.Second)
	}
	if input := inputWALRecord(spec.GetInputId(), spec.GetSender(), spec.GetPrompt(), spec.GetInputParts()); input != nil {
		ar.inputs.expect(input, spec.GetPrompt() == "").accepted = true
	}

	k.mu.Lock()
	delete(k.openingRuns, spec.GetRunId())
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

	ownsWorkspace = false
	ownsScope = false
	k.wg.Go(func() { k.consumeSession(ar) })

	return &agentdv1.StartRunResponse{
		RunId:     spec.GetRunId(),
		SessionId: spec.GetSessionId(),
		StreamId:  streamID,
		State:     agentdv1.RunState_RUN_STATE_RUNNING,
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
	var id [16]byte
	rand.Read(id[:])
	var timestamp [8]byte
	binary.BigEndian.PutUint64(timestamp[:], uint64(time.Now().UnixMilli()))
	copy(id[:6], timestamp[2:])
	id[6] = id[6]&0x0f | 0x70
	id[8] = id[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", id[:4], id[4:6], id[6:8], id[8:10], id[10:])
}
