package core

import (
	"context"
	"errors"
	"sync"
	"time"

	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type activeRun struct {
	scopeToken            string
	broker                spi.AgentBrokerSession
	skills                *spi.MaterializedSkills
	sandboxStagingDir     string
	prepared              spi.PreparedWorkspace
	workspaceLease        *workspaceLease
	snapshotBeforeCleanup snapshotCleanupConfig
	hookContext           *agentdv1.HookRunContext
	runID                 string
	sessionID             string
	runtimeID             string
	streamID              string
	leaseEpoch            int64 // mutated under kernel per-run lock and stopMu; readable under either
	origin                agentdv1.RunOrigin
	record                spi.RunRecord
	session               spi.RuntimeSession
	workspace             spi.WorkspaceProvider
	redactor              *Redactor
	deadline              time.Time
	watchdog              runWatchdog
	outputSchema          *outputSchema
	strictOutputSchema    bool
	includeWorkspacePatch bool
	workspaceSummary      *agentdv1.WorkspaceSummary
	appliedSkills         []*agentdv1.SkillReceipt
	skillCachePaths       []string
	inputs                inputQueue
	evaluations           interactionEvaluations

	warm             *warmSession
	warmTurn         bool
	parked           bool
	closeAfterTurn   bool
	hasModelProvider bool
	turn             turnProgress
	turnStartSeq     uint64
	turnID           string
	pendingTurns     int
	usageSeq         uint64
	usageSnapshot    *agentdv1.UsageMetrics
	delivering       bool
	activeSubturns   map[string]struct{}

	commandGate   chan struct{}
	stopMu        sync.Mutex
	cancelCommand context.CancelFunc
	intent        runStop
	stop          chan struct{}
	done          chan struct{}
	cleanup       agentdv1.CleanupState
	finishErr     error
}

// occupiesSlot reports whether this resident session is doing work that needs
// an execution slot. Only a local, unleased session that has completed a turn
// and has no active tools, interactions, subagent turns, or pending inputs can
// release its slot while remaining addressable for follow-ups.
func (ar *activeRun) occupiesSlot() bool {
	if ar == nil {
		return false
	}
	if ar.origin == originRemote {
		return true
	}
	if ar.watchdog.hasActiveWork() || ar.inputs.hasPending() {
		return true
	}
	ar.stopMu.Lock()
	defer ar.stopMu.Unlock()
	if ar.leaseEpoch > 0 {
		return true
	}
	select {
	case <-ar.stop:
		return true
	default:
	}
	return ar.turn != turnIdle || ar.pendingTurns > 0 || ar.delivering || len(ar.activeSubturns) > 0
}

type runStop struct {
	cancelled bool
	timedOut  bool
	fenced    bool
	abort     bool
	force     bool
	reason    string
	failure   *agentdv1.FailureDetail
}

func (s runStop) hasOutcome() bool {
	return s.cancelled || s.timedOut || s.failure != nil
}

func (ar *activeRun) requestStop(intent runStop) {
	ar.stopMu.Lock()
	defer ar.stopMu.Unlock()
	ar.requestStopLocked(intent)
}

// stopForShutdown closes a cleanly completed local idle session without marking
// it cancelled so its completed turn state and native handle survive shutdown.
// Active, remote/leased, or unfinished sessions are aborted and cancelled.
func (ar *activeRun) stopForShutdown() {
	idle := ar.origin != originRemote && !ar.watchdog.hasActiveWork() && !ar.inputs.hasPending()
	ar.stopMu.Lock()
	defer ar.stopMu.Unlock()
	if idle && ar.leaseEpoch == 0 && ar.turn == turnIdle && ar.pendingTurns == 0 && !ar.delivering && len(ar.activeSubturns) == 0 {
		ar.requestStopLocked(runStop{reason: "daemon shutting down"})
		return
	}
	ar.requestStopLocked(runStop{abort: true, cancelled: true, reason: "daemon shutting down"})
}

func (ar *activeRun) requestStopLocked(intent runStop) {
	if intent.failure != nil {
		select {
		case <-ar.stop:
			return
		default:
		}
	}
	if intent.fenced || (intent.hasOutcome() && !ar.intent.fenced && !ar.intent.hasOutcome()) {
		ar.intent = intent
	}
	ar.intent.force = ar.intent.force || intent.force
	select {
	case <-ar.stop:
	default:
		close(ar.stop)
		if ar.cancelCommand != nil {
			ar.cancelCommand()
		}
	}
}

func (ar *activeRun) beginCommand(ctx context.Context) (context.Context, func()) {
	ar.stopMu.Lock()
	defer ar.stopMu.Unlock()
	select {
	case <-ar.stop:
		return ctx, nil
	default:
		commandCtx, cancel := context.WithCancel(ctx)
		ar.cancelCommand = cancel
		return commandCtx, func() {
			ar.stopMu.Lock()
			ar.cancelCommand = nil
			ar.stopMu.Unlock()
			cancel()
		}
	}
}

func (ar *activeRun) stopReason() runStop {
	ar.stopMu.Lock()
	defer ar.stopMu.Unlock()
	return ar.intent
}

func (ar *activeRun) retireQueuedTurns(count int) {
	if count <= 0 {
		return
	}
	ar.stopMu.Lock()
	defer ar.stopMu.Unlock()
	ar.pendingTurns -= min(count, ar.pendingTurns)
	ar.closeIfIdleLocked()
}

func (ar *activeRun) closeIfIdleLocked() {
	if ar.closeAfterTurn && ar.turn == turnIdle && !ar.delivering && ar.pendingTurns == 0 {
		ar.requestStopLocked(runStop{reason: "turn completed"})
	}
}

func (ar *activeRun) hasWarmTurn() bool {
	ar.stopMu.Lock()
	defer ar.stopMu.Unlock()
	return ar.warmTurn && ar.turn == turnIdle && ar.pendingTurns == 0
}

func (ar *activeRun) closeSession() {
	// An interrupted command still owns the driver until it returns.
	ar.commandGate <- struct{}{}
	defer func() { <-ar.commandGate }()
	intent := ar.stopReason()
	if ar.warm != nil {
		if ar.warm.bridge != nil {
			ar.warm.bridge.Revoke()
		}
		if ar.warm.session != nil && ar.warm.canPark() && ar.hasWarmTurn() && !intent.hasOutcome() && !intent.fenced && !intent.force && !intent.abort && ar.warm.session.ParkForReuse() {
			ar.warm.host.useRedactor(nil)
			ar.parked = true
			return
		}
	}
	if intent.abort {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = ar.session.Abort(ctx, intent.reason)
		cancel()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ar.cleanup = ar.session.Close(ctx, ar.stopReason().force)
}

func (k *Kernel) activeRun(runID string) *activeRun {
	k.mu.RLock()
	defer k.mu.RUnlock()
	return k.activeRuns[runID]
}

// FenceRun retires this daemon's lease. RPCs tied to a known epoch pass it to
// keep a late response from stopping a replacement run.
func (k *Kernel) FenceRun(ctx context.Context, runID string, epoch ...int64) error {
	lock := k.runLock(runID)
	lock.Lock()
	ar := k.activeRun(runID)
	if ar != nil {
		matches := ar.leaseEpoch > 0 && (len(epoch) == 0 || epoch[0] == ar.leaseEpoch)
		if matches {
			ar.requestStop(runStop{fenced: true, force: true})
		}
		lock.Unlock()
		if matches {
			return waitForRun(ctx, ar)
		}
		return nil
	}
	defer lock.Unlock()
	rec, err := k.store.GetRun(ctx, runID)
	if errors.Is(err, spi.ErrRunNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if rec.LeaseEpoch == 0 || (len(epoch) > 0 && epoch[0] != rec.LeaseEpoch) {
		return nil
	}
	return k.fenceStoredRun(ctx, rec)
}

func (k *Kernel) fenceStoredRun(ctx context.Context, rec spi.RunRecord) error {
	seq, _, err := k.store.GetStreamCursor(ctx, rec.StreamID)
	if err != nil {
		return err
	}
	event, err := k.terminalEvent(ctx, rec, seq)
	if err != nil || event.GetFailure().GetCode() == agentdv1.FailureCode_FAILURE_CODE_FENCING_REJECTED {
		return err
	}
	report := &agentdv1.CompleteRunRequest{
		TerminalState: agentdv1.RunState_RUN_STATE_FAILED, CleanupState: rec.CleanupState,
		NativeSessionHandle: rec.NativeSessionHandle, Usage: event.GetUsage(),
		Failure: fencingFailure(), CompletedAt: timestamppb.Now(),
	}
	terminal, err := k.persistTerminal(ctx, rec, report, seq, true)
	if terminal != nil {
		k.broadcast(terminal)
	}
	return err
}

func waitForRun(ctx context.Context, ar *activeRun) error {
	select {
	case <-ar.done:
		return ar.finishErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

// UpdateLeaseEpoch keeps the durable WAL and pending terminal on the epoch
// returned by RenewLease, including a terminal persisted during the RPC.
func (k *Kernel) UpdateLeaseEpoch(ctx context.Context, runID string, previous, current int64) error {
	if previous <= 0 || current <= previous {
		return nil
	}
	lock := k.runLock(runID)
	lock.Lock()
	defer lock.Unlock()
	ar := k.activeRun(runID)
	if ar != nil && (ar.leaseEpoch != previous || ar.stopReason().fenced) {
		return nil
	}
	if err := k.store.RenewRunLease(ctx, runID, previous, current); err != nil {
		return err
	}
	if ar != nil {
		ar.stopMu.Lock()
		ar.leaseEpoch = current
		ar.stopMu.Unlock()
		ar.record.LeaseEpoch = current
	}
	return nil
}
