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
	agentBroker       spi.AgentBrokerFactory
	localEndpoint     string
	localAuthEnabled  bool
	scopedTokens      map[string]scopedRunToken
	runtimes          *spi.RuntimeRegistry
	workspaces        *spi.WorkspaceRegistry
	store             spi.Store
	bus               spi.EventBus
	hooks             []spi.RecordHook
	lifecycleHooks    []spi.LifecycleHook
	allowedSkillRoots []string

	mu               sync.RWMutex
	globalSecrets    map[string]struct{}
	startupRedactors map[*Redactor]struct{}
	activeRuns       map[string]*activeRun
	openingRuns      map[string]agentdv1.RunOrigin
	pumps            map[*activeRun]struct{}
	subscribers      map[string]map[chan struct{}]struct{}

	admission    sync.Mutex
	startups     map[*context.CancelFunc]struct{}
	shutdownDone chan struct{}
	shutdownErr  error
	pruning      bool
	stopping     bool
	wg           sync.WaitGroup
	lockSeed     maphash.Seed
	runLocks     [64]sync.Mutex
	cmdLocks     [64]sync.Mutex
	hybrid       hybridConfiguration
	mergeMu      sync.Mutex
	storage      kernelStorage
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
		subscribers: make(map[string]map[chan struct{}]struct{}),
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
func (k *Kernel) StartRun(ctx context.Context, spec *agentdv1.RunSpec, leaseEpoch int64, idempotencyKey ...string) (*agentdv1.StartRunResponse, error) {
	return k.startRun(ctx, spec, leaseEpoch, "start", idempotencyKey...)
}

func (k *Kernel) startRun(ctx context.Context, spec *agentdv1.RunSpec, leaseEpoch int64, operation string, idempotencyKey ...string) (*agentdv1.StartRunResponse, error) {
	if spec == nil {
		return nil, fmt.Errorf("%w: run spec is required", ErrInvalidSessionRequest)
	}
	if leaseEpoch < 0 {
		return nil, fmt.Errorf("%w: lease epoch must be non-negative", ErrInvalidSessionRequest)
	}
	spec = proto.CloneOf(spec)
	var key, fingerprint string
	if len(idempotencyKey) > 0 && idempotencyKey[0] != "" {
		key = keyedRunID(operation, idempotencyKey[0])
		fingerprint = fmt.Sprintf("%x", requestFingerprint(spec))
		if spec.GetRunId() == "" {
			spec.RunId = key
		}
	}
	if spec.GetRunId() == "" {
		spec.RunId = mustUUIDv7()
	}
	if spec.GetSessionId() == "" {
		spec.SessionId = mustUUIDv7()
	}

	ctx, end, err := k.beginStartup(ctx)
	if err != nil {
		return nil, err
	}
	defer end()
	origin := originForEpoch(leaseEpoch)
	prepareWorkspace := spec.GetWorkspace() != nil

	var redactor *Redactor
	defer func() { k.untrackStartupRedactor(redactor) }()
	var policy HybridPolicy
	var bundle *agentdv1.CapabilityBundle
	admit := func() error {
		policy, bundle = k.hybridSnapshot()
		modelFromProvider := spec.GetModel() == ""
		if err := mergeProviderAndSkills(spec, bundle); err != nil {
			return err
		}
		redactor = k.newRunRedactor(spec)
		if err := k.mergeRunCapabilities(ctx, spec, origin, policy, bundle); err != nil {
			return err
		}
		registerMCPSecrets(redactor, spec.GetMcpServers())
		registerTransferSecrets(redactor, spec.GetWorkspace().GetRestoreTransfer())
		registerEnvSecrets(redactor, spec.GetWorkspace().GetEnvVars())
		if err := k.beforeStartRun(ctx, spec, origin, policy, bundle, redactor, modelFromProvider); err != nil {
			return err
		}
		return k.checkLocalScopeAuth(spec)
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
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if key != "" {
		matches, err := k.store.ReserveRunCreation(ctx, key, fingerprint, spec.GetRunId())
		if err != nil {
			return nil, err
		}
		if !matches {
			return nil, ErrIdempotencyConflict
		}
	}

	previous, err := k.store.GetRun(ctx, spec.GetRunId())
	if err != nil && !errors.Is(err, spi.ErrRunNotFound) {
		return nil, err
	}
	// A local fork must create a new run, even if a supplied ID collides
	// with an existing local run eligible for the usual StartRun replay.
	if err == nil && leaseEpoch == 0 && spec.GetForkSession() && key == "" {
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
	snapshot := workspaceSnapshotPolicy(spec, guard)
	if prepareWorkspace {
		var err error
		provider, prepared, err = k.prepareRunWorkspace(ctx, spec, originForEpoch(leaseEpoch), policy, guard, redactor)
		if err != nil {
			return nil, err
		}
		ownsWorkspace = true
		defer func() {
			if ownsWorkspace {
				record := spi.RunRecord{RunID: spec.GetRunId(), SessionID: spec.GetSessionId(), Workdir: prepared.Path}
				k.cleanupWorkspace(ctx, provider, record, prepared, agentdv1.RunState_RUN_STATE_FAILED, snapshot, redactor)
			}
		}()
		if err := k.trackWorktree(ctx, spec.GetRunId(), spec.GetSessionId(), prepared, artifactActive, snapshot); err != nil {
			return nil, fmt.Errorf("record managed workspace: %w", err)
		}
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

	skills, err := k.materializeSkills(spec.GetSkills())
	ownsSkills := skills != nil
	defer func() {
		if ownsSkills {
			k.cleanupSkills(ctx, skills)
		}
	}()
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrWorkspacePrecondition, scrubAgentOpenError(redactor, err))
	}

	if err := k.trackSkills(ctx, spec, skills); err != nil {
		return nil, fmt.Errorf("record skill projection: %w", err)
	}

	sess, err := drv.OpenSession(ctx, spi.OpenRequest{
		Spec:            spec,
		ResolvedWorkdir: prepared.Path,
		Host:            &sessionHost{redactor: redactor, bus: k.bus},
		Skills:          skills,
		ScratchDir:      k.scratchDir(),
		SessionStoreDir: k.sessionStoreDir(),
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
		scopeToken: scopeToken, broker: broker, skills: skills,
		snapshotBeforeCleanup: snapshot,
		runID:                 record.RunID, sessionID: record.SessionID, runtimeID: record.RuntimeID,
		streamID: streamID, leaseEpoch: leaseEpoch, origin: meta.Origin, record: record,
		session: sess, workspace: provider, prepared: prepared, hookContext: runHookContext(spec, meta.Origin), redactor: redactor, stop: make(chan struct{}), done: make(chan struct{}),
	}
	ownsSkills = false
	ar.hookContext.StreamId = streamID
	if duration := spec.GetMaxDurationSeconds(); duration > 0 {
		ar.deadline = now.Add(time.Duration(duration) * time.Second)
	}
	if input := inputWALRecord(spec.GetInputId(), spec.GetSender(), spec.GetPrompt(), spec.GetInputParts()); input != nil {
		ar.inputs.expect(input, spec.GetPrompt() == "").accepted = true
	}

	k.admission.Lock()
	if k.stopping {
		ar.requestStop(runStop{abort: true, cancelled: true, reason: "daemon shutting down"})
	}
	k.mu.Lock()
	delete(k.openingRuns, spec.GetRunId())
	k.activeRuns[spec.GetRunId()] = ar
	k.pumps[ar] = struct{}{}
	k.mu.Unlock()
	k.admission.Unlock()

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
