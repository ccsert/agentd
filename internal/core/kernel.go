package core

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
)

// Kernel is the plugin-agnostic, storage-agnostic, transport-agnostic execution
// micro-kernel. Every runtime, workspace, hook, and subscriber enters through spi.
type Kernel struct {
	agentBroker           spi.AgentBrokerFactory
	localEndpoint         string
	localAuthEnabled      bool
	maxRecordPayloadBytes int
	scopedTokens          map[string]scopedRunToken
	runtimes              *spi.RuntimeRegistry
	workspaces            *spi.WorkspaceRegistry
	store                 spi.Store
	bus                   spi.EventBus
	hooks                 []spi.RecordHook
	lifecycleHooks        []spi.LifecycleHook

	mu                    sync.RWMutex
	globalSecrets         map[string]struct{}
	startupRedactors      map[*Redactor]struct{}
	activeRuns            map[string]*activeRun
	openingRuns           map[string]agentdv1.RunOrigin
	pumps                 map[*activeRun]struct{}
	subscribers           map[string]map[*streamSubscriber]struct{}
	workspaceLeases       map[string]string
	workspaceLeaseChanged map[string]chan struct{}

	admission    sync.Mutex
	startups     map[*context.CancelFunc]struct{}
	shutdownDone chan struct{}
	shutdownErr  error
	pruning      bool
	stopping     bool
	wg           sync.WaitGroup
	runLocks     identityLocks
	cmdLocks     identityLocks
	hybrid       hybridConfiguration
	changes      workspaceChanges
	storage      kernelStorage
	warm         warmPool
	preparing    map[string]*pendingProcess
}

type sessionHost struct {
	mu                 sync.Mutex
	redactor           *Redactor
	retainSecrets      bool
	secretLimitReached bool
	processSecrets     map[string]struct{}
	bus                spi.EventBus
}

func (h *sessionHost) RegisterSecret(secret string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.redactor == nil {
		return
	}
	h.redactor.RegisterSecret(secret)
	if h.retainSecrets && len(strings.TrimSpace(secret)) >= 8 {
		if len(h.processSecrets) >= 128 {
			h.secretLimitReached = true
			return
		}
		h.processSecrets[secret] = struct{}{}
	}
}

func (h *sessionHost) useRedactor(redactor *Redactor) {
	h.mu.Lock()
	h.redactor = redactor
	if redactor != nil {
		for secret := range h.processSecrets {
			redactor.RegisterSecret(secret)
		}
	}
	h.mu.Unlock()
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
	k := &Kernel{
		maxRecordPayloadBytes: defaultMaxRecordPayloadBytes,
		runtimes:              runtimes,
		workspaces:            workspaces,
		store:                 st,
		bus:                   bus,
		hooks:                 hooks,
		activeRuns:            make(map[string]*activeRun),
		openingRuns:           make(map[string]agentdv1.RunOrigin),
		pumps:                 make(map[*activeRun]struct{}),
		subscribers:           make(map[string]map[*streamSubscriber]struct{}),
		workspaceLeases:       make(map[string]string),
		workspaceLeaseChanged: make(map[string]chan struct{}),
	}
	k.changes = workspaceChanges{
		receipts: st, resolve: k.resolveRunWorkspace,
		redactor: k.workspaceRedactor, refreshSecrets: k.seedGlobalSecrets,
	}
	k.storage.snapshots = snapshotManager{
		inventory: st, workspaces: workspaces, scratch: &k.storage.scratch,
		runIdentity: k.snapshotRunIdentity, checkRestoreDestination: k.checkRestoreDestination,
	}
	return k
}

func (k *Kernel) Runtimes() *spi.RuntimeRegistry     { return k.runtimes }
func (k *Kernel) Workspaces() *spi.WorkspaceRegistry { return k.workspaces }

// ActiveRunCount includes runs that have reserved a slot but are still
// preparing their workspace or opening a runtime session. Resident sessions
// whose latest turn is idle remain addressable for follow-ups but do not count
// against the execution capacity.
func (k *Kernel) ActiveRunCount() int {
	return k.ActiveRunCountIncluding(nil)
}

// ActiveRunCountIncluding counts additional distinct run IDs only if the
// kernel has not already reserved their slots. Read both maps under one lock
// so a run moving from opening to active always occupies exactly one slot.
func (k *Kernel) ActiveRunCountIncluding(ids map[string]struct{}) int {
	k.mu.RLock()
	defer k.mu.RUnlock()
	count := len(k.openingRuns)
	for _, ar := range k.activeRuns {
		if ar.occupiesSlot() {
			count++
		}
	}
	for id := range ids {
		if _, opening := k.openingRuns[id]; !opening && k.activeRuns[id] == nil {
			count++
		}
	}
	return count
}

func (k *Kernel) HeldRunIDs(ctx context.Context) ([]string, error) {
	policy, _ := k.hybridSnapshot()
	capacity := policy.MaxRemoteConcurrentRuns
	if capacity <= 0 {
		capacity = policy.MaxConcurrentRuns
	}
	return k.HeldRunIDsForCapacity(ctx, capacity)
}

// HeldRunIDsForCapacity preserves the historical reconciliation window on
// small nodes and covers all possible remote slots on larger ones.
func (k *Kernel) HeldRunIDsForCapacity(ctx context.Context, capacity int) ([]string, error) {
	runs, err := k.store.ListLeasedRuns(ctx, int64(max(256, capacity)))
	if err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(runs))
	for _, run := range runs {
		ids = append(ids, run.RunID)
	}
	return ids, nil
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
	schema, err := parseRunOutputSchema(spec.GetOutputSchemaJson())
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidSessionRequest, err)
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
	k.selectRemoteWorkspace(spec, origin)
	prepareWorkspace := spec.GetWorkspace() != nil

	var redactor *Redactor
	defer func() { k.untrackStartupRedactor(redactor) }()
	var policy HybridPolicy
	var bundle *agentdv1.CapabilityBundle
	admit := func() error {
		policy, bundle = k.hybridSnapshot()
		modelFromProvider := spec.GetModel() == ""
		redactor = k.newRunRedactor(spec)
		registerSkillTransferSecrets(redactor, spec.GetSkills())
		registerSkillTransferSecrets(redactor, bundle.GetSkills())
		if err := mergeProviderAndSkills(spec, bundle, redactor); err != nil {
			return err
		}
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
	lease := &workspaceLease{kernel: k, owner: spec.GetRunId()}
	var provider spi.WorkspaceProvider
	var writeKey string
	var waitCtx context.Context
	var cancelWait context.CancelFunc
	defer func() {
		if cancelWait != nil {
			cancelWait()
		}
	}()
	waitForWorkspace := func(changed <-chan struct{}) error {
		if waitCtx == nil {
			waitCtx, cancelWait = context.WithTimeout(ctx, time.Duration(min(spec.GetWorkspace().GetWriteLockWaitSeconds(), 3600))*time.Second)
		}
		select {
		case <-changed:
			return nil
		case <-waitCtx.Done():
			if err := ctx.Err(); err != nil {
				return err
			}
			return workspaceBusyError(writeKey)
		}
	}

	lock := k.runLock(spec.GetRunId())
	tryStart := func() (*agentdv1.StartRunResponse, func() error, error) {
		if err := lock.lockContext(ctx); err != nil {
			return nil, nil, err
		}
		defer lock.Unlock()
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		if ar := k.activeRun(spec.GetRunId()); ar != nil && leaseEpoch > ar.leaseEpoch {
			if ar.origin == originLocal {
				return nil, nil, policyRejected("remote dispatch cannot replace a local run")
			}
			if redactor == nil {
				if err := admit(); err != nil {
					return nil, nil, err
				}
			}
			ar.requestStop(runStop{fenced: true, force: true})
			return nil, func() error { return waitForRun(ctx, ar) }, nil
		}
		if key != "" {
			matches, err := k.store.ReserveRunCreation(ctx, key, fingerprint, spec.GetRunId())
			if err != nil {
				return nil, nil, err
			}
			if !matches {
				return nil, nil, ErrIdempotencyConflict
			}
		}

		previous, err := k.store.GetRun(ctx, spec.GetRunId())
		if err != nil && !errors.Is(err, spi.ErrRunNotFound) {
			return nil, nil, err
		}
		// A local fork must create a new run, even when StartRun would replay a local run.
		if err == nil && leaseEpoch == 0 && spec.GetForkSession() && key == "" {
			return nil, nil, ErrForkRunIDInUse
		}
		if err == nil && previous.LeaseEpoch >= leaseEpoch {
			if previous.LeaseEpoch != leaseEpoch {
				return nil, nil, errors.New("run lease has been superseded")
			}
			return &agentdv1.StartRunResponse{
				RunId: previous.RunID, SessionId: previous.SessionID,
				StreamId: previous.StreamID, State: previous.State,
			}, nil, nil
		}
		if err == nil && previous.LeaseEpoch == 0 {
			return nil, nil, policyRejected("remote dispatch cannot replace a local run")
		}
		if redactor == nil {
			if err := admit(); err != nil {
				return nil, nil, err
			}
		}
		if prepareWorkspace && provider == nil {
			ws := spec.GetWorkspace()
			var resolveErr error
			provider, resolveErr = k.resolveRunStartWorkspace(ctx, ws, origin, policy, bundle.GetPolicy(), redactor)
			if resolveErr != nil {
				return nil, nil, resolveErr
			}
			writeKey, resolveErr = workspaceWriteKey(ctx, provider, spec.GetSessionId(), ws, redactor)
			if resolveErr != nil {
				return nil, nil, resolveErr
			}
		}
		if waitCtx != nil && waitCtx.Err() != nil {
			if err := ctx.Err(); err != nil {
				return nil, nil, err
			}
			return nil, nil, workspaceBusyError(writeKey)
		}
		if changed := lease.tryAcquire(writeKey); changed != nil {
			if spec.GetWorkspace().GetWriteLockWaitSeconds() <= 0 {
				return nil, nil, workspaceBusyError(writeKey)
			}
			return nil, func() error { return waitForWorkspace(changed) }, nil
		}
		response, openErr := k.launchRun(ctx, spec, leaseEpoch, previous, err == nil, policy, bundle.GetPolicy(), redactor, provider, lease, schema)
		return response, nil, openErr
	}
	for {
		response, wait, err := tryStart()
		if wait == nil {
			return response, err
		}
		// Let the current run finish before retrying admission.
		if err := wait(); err != nil {
			return nil, err
		}
	}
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
