package transport

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var (
	errClaimCapacity   = errors.New("claim start queue is full")
	errClaimSuperseded = errors.New("run lease has been superseded")
	errClaimReleased   = errors.New("claim released by control plane")
	errClaimCancelled  = errors.New("claim cancelled by control plane")
)

type claimStart struct {
	spec    *pb.RunSpec
	epoch   int64
	expires time.Time
	done    chan struct{}

	// Protected by the pool mutex until the start is detached from the pool.
	cancel   context.CancelCauseFunc
	cause    error
	command  *pb.CommandEnvelope
	finished bool
}

type claimPool struct {
	mu     sync.Mutex
	starts map[string]*claimStart
	queue  chan *claimStart
	wg     sync.WaitGroup
}

func (t *TunnelClient) startClaimPool(ctx context.Context, reg *registration) *claimPool {
	workers := max(t.cfg.MaxRemoteConcurrentRuns, t.cfg.MaxConcurrentRuns, 1)
	p := &claimPool{
		starts: make(map[string]*claimStart),
		queue:  make(chan *claimStart, workers),
	}
	if t.cfg.EffectiveRemoteDispatchMode() != config.RemoteDispatchModeDisabled {
		for range workers {
			p.wg.Go(func() {
				for ctx.Err() == nil {
					select {
					case <-ctx.Done():
						return
					case job := <-p.queue:
						t.startClaim(ctx, reg, p, job)
					}
				}
			})
		}
	}
	return p
}

func (t *TunnelClient) enqueueClaim(ctx context.Context, reg *registration, p *claimPool, claimed *pb.ClaimedRun) error {
	if reg.draining.Load() || t.cfg.EffectiveRemoteDispatchMode() == config.RemoteDispatchModeDisabled {
		return nil
	}
	spec, lease := claimed.GetSpec(), claimed.GetLease()
	id, epoch := spec.GetRunId(), lease.GetLeaseEpoch()
	if id == "" || epoch <= 0 || (lease.GetRunId() != "" && lease.GetRunId() != id) {
		t.logger.Warn("control plane returned an invalid assignment", "run_id", id)
		return nil
	}
	expires := time.Now().Add(reg.leaseTTL)
	if lease.GetExpiresAt() != nil {
		expires = lease.GetExpiresAt().AsTime()
	}
	if !time.Now().Before(expires) {
		t.logger.Warn("control plane assigned an expired lease", "run_id", id, "epoch", epoch)
		return nil
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	previous := p.starts[id]
	if previous != nil && previous.epoch >= epoch {
		return nil
	}
	job := &claimStart{spec: spec, epoch: epoch, expires: expires, done: make(chan struct{})}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case p.queue <- job:
		p.starts[id] = job
		if previous != nil {
			previous.stop(errClaimSuperseded, nil)
		}
		return nil
	default:
		return errClaimCapacity
	}
}

func (job *claimStart) stop(cause error, cmd *pb.CommandEnvelope) {
	if job.cause != nil && cause == errClaimCancelled {
		return
	}
	job.cause, job.command = cause, cmd
	if job.cancel != nil {
		job.cancel(cause)
	}
}

// pendingCommand lets a cancellation at the head of the queue interrupt startup.
// Other commands may wait for the run or be retried by polling.
func (p *claimPool) pendingCommand(cmd *pb.CommandEnvelope, interruptStartup bool) (*pb.CommandResult, <-chan struct{}) {
	result, done, _ := p.pendingCommandWithEpoch(cmd, interruptStartup)
	return result, done
}

func (p *claimPool) pendingCommandWithEpoch(cmd *pb.CommandEnvelope, interruptStartup bool) (*pb.CommandResult, <-chan struct{}, int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	job := p.starts[cmd.GetRunId()]
	if job == nil {
		return nil, nil, 0
	}
	if interruptStartup && !job.finished && cmd.GetCancelRun() != nil && cmd.GetCommandId() != "" {
		job.stop(errClaimCancelled, cmd)
		return &pb.CommandResult{
			RunId: cmd.GetRunId(), CommandId: cmd.GetCommandId(), Accepted: true, ProcessedAt: timestamppb.Now(),
		}, nil, job.epoch
	}
	return nil, job.done, job.epoch
}

func (p *claimPool) release(id string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if job := p.starts[id]; job != nil {
		job.stop(errClaimReleased, nil)
	}
}

func (p *claimPool) startingIDs() []string {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	ids := make([]string, 0, len(p.starts))
	for id := range p.starts {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

func (t *TunnelClient) runOccupancy(ctx context.Context, p *claimPool, remoteLimit int) ([]string, int, int, error) {
	if remoteLimit <= 0 {
		remoteLimit = t.cfg.EffectiveMaxRemoteConcurrentRuns()
	}
	starting := p.startingIDs()
	held, err := t.kernel.HeldRunIDsForCapacity(ctx, remoteLimit)
	if err != nil {
		return nil, 0, 0, err
	}
	// Keep durable leases in storage order, then append unpersisted starts.
	remote := make(map[string]struct{}, len(held)+len(starting))
	for _, id := range held {
		remote[id] = struct{}{}
	}
	for _, id := range starting {
		if _, exists := remote[id]; !exists {
			held = append(held, id)
			remote[id] = struct{}{}
		}
	}
	// A lease may be persisted before startup has handed off to the active run.
	return held, t.kernel.ActiveRunCountIncluding(remote), len(remote), nil
}

func (t *TunnelClient) startClaim(ctx context.Context, reg *registration, p *claimPool, job *claimStart) {
	id := job.spec.GetRunId()
	defer close(job.done)
	startCtx, stop := context.WithDeadline(ctx, job.expires)
	defer stop()
	startCtx, cancel := context.WithCancelCause(startCtx)
	defer cancel(nil)
	p.mu.Lock()
	job.cancel = cancel
	if job.cause != nil {
		cancel(job.cause)
	}
	p.mu.Unlock()

	unlock := t.lockRun(id, true)
	defer unlock()
	var started *pb.StartRunResponse
	err := startCtx.Err()
	if err == nil {
		started, err = t.kernel.StartRun(startCtx, job.spec, job.epoch)
	}
	p.mu.Lock()
	job.finished = true
	cause, cmd := job.cause, job.command
	if err == nil || cause == errClaimSuperseded {
		if p.starts[id] == job {
			delete(p.starts, id)
		}
	}
	p.mu.Unlock()

	if err == nil {
		if started.GetState() == pb.RunState_RUN_STATE_RUNNING {
			t.rememberLease(id, job.epoch, timestamppb.New(job.expires), reg.leaseTTL)
			// Cancellation may have raced with persistence of the running state.
			if cmd != nil {
				commandCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), rpcTimeout)
				defer stop()
				if _, err := t.executeCommand(commandCtx, cmd); err != nil {
					t.logger.Warn("could not cancel run after startup", "run_id", id, "epoch", job.epoch)
				}
			}
		}
		return
	}
	defer func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		if p.starts[id] == job {
			delete(p.starts, id)
		}
	}()
	superseded := cause == errClaimSuperseded || err.Error() == errClaimSuperseded.Error()
	if cause == errClaimCancelled || cause == errClaimReleased {
		ctx = context.WithoutCancel(ctx)
		err = context.Canceled
	}
	failure := claimFailure(err)
	if superseded {
		failure = startupFailure(pb.FailureCode_FAILURE_CODE_FENCING_REJECTED)
	}
	// Diagnostic values must not include any text returned by the subprocess;
	// attach a safe classified hint when available for workspace/startup triage.
	redactor := core.NewRedactor(t.token)
	for _, secret := range job.spec.GetRunCredentials() {
		redactor.RegisterSecret(secret)
	}
	if !superseded && failure.GetEvidence() == "" {
		if hint := classifyStartupHint(err); hint != "" {
			failure.Evidence = hint
		}
	}
	runID, _ := redactor.Scrub(id)
	runtimeID, _ := redactor.Scrub(job.spec.GetRuntimeId())
	t.logger.Warn("assigned run could not start", "run_id", runID, "runtime_id", runtimeID,
		"epoch", job.epoch, "code", failure.GetCode().String(), "reason", failure.GetMessage(), "hint", failure.GetEvidence())
	if !superseded && time.Now().Before(job.expires) && ctx.Err() == nil {
		t.reportClaimFailure(ctx, reg, p, job, failure)
	}
}

func claimFailure(err error) *pb.FailureDetail {
	const busy = pb.FailureCode_FAILURE_CODE_WORKSPACE_BUSY
	var policy *core.PolicyError
	var startup *spi.StartupError
	switch {
	case errors.Is(err, spi.ErrWorkspaceBusy), errors.As(err, &policy) && policy.Code == busy:
		return startupFailure(busy)
	case errors.As(err, &policy):
		return &pb.FailureDetail{Code: policy.Code, Message: "run startup rejected by policy"}
	case errors.Is(err, core.ErrRuntimeNotRegistered):
		return &pb.FailureDetail{Code: pb.FailureCode_FAILURE_CODE_RUNTIME_NOT_INSTALLED, Message: "runtime is not registered"}
	case errors.Is(err, core.ErrWorkspacePrecondition):
		return startupFailure(pb.FailureCode_FAILURE_CODE_WORKSPACE_ERROR)
	case errors.As(err, &startup):
		return startupFailure(startup.Code)
	case errors.Is(err, context.DeadlineExceeded):
		return startupFailure(pb.FailureCode_FAILURE_CODE_TIMEOUT)
	case errors.Is(err, context.Canceled):
		return startupFailure(pb.FailureCode_FAILURE_CODE_CANCELLED)
	default:
		return startupFailure(pb.FailureCode_FAILURE_CODE_INTERNAL)
	}
}

func startupFailure(code pb.FailureCode) *pb.FailureDetail {
	failure := &pb.FailureDetail{Code: code}
	switch code {
	case pb.FailureCode_FAILURE_CODE_RUNTIME_NOT_INSTALLED:
		failure.Message = "runtime executable was not found"
	case pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION:
		failure.Message = "runtime could not apply a requested option"
	case pb.FailureCode_FAILURE_CODE_AUTH_EXPIRED:
		failure.Message = "runtime authentication is required or has expired"
	case pb.FailureCode_FAILURE_CODE_RATE_LIMITED:
		failure.Message, failure.Retryable = "runtime was rate limited during startup", true
	case pb.FailureCode_FAILURE_CODE_BUDGET_EXCEEDED:
		failure.Message = "runtime budget was exceeded during startup"
	case pb.FailureCode_FAILURE_CODE_POLICY_REJECTED:
		failure.Message = "runtime startup was rejected by policy"
	case pb.FailureCode_FAILURE_CODE_RESUME_REJECTED:
		failure.Message = "runtime could not resume the native session; verify the runtime, machine and session handle"
	case pb.FailureCode_FAILURE_CODE_RESUME_UNSAFE:
		failure.Message = "runtime could not safely resume the native session"
	case pb.FailureCode_FAILURE_CODE_WORKSPACE_BUSY:
		failure.Message, failure.Retryable = "workspace is busy", true
	case pb.FailureCode_FAILURE_CODE_WORKSPACE_ERROR:
		failure.Message = "workspace preparation failed"
	case pb.FailureCode_FAILURE_CODE_TIMEOUT:
		failure.Message, failure.Retryable = "run startup timed out", true
	case pb.FailureCode_FAILURE_CODE_CANCELLED:
		failure.Message = "run startup was cancelled"
	case pb.FailureCode_FAILURE_CODE_FENCING_REJECTED:
		failure.Message = "run startup lease was superseded"
	case pb.FailureCode_FAILURE_CODE_PROCESS_CRASHED:
		failure.Message = "runtime process exited during startup"
	default:
		failure.Message = "run startup failed"
	}
	return failure
}

func (t *TunnelClient) reportClaimFailure(ctx context.Context, reg *registration, p *claimPool, job *claimStart, failure *pb.FailureDetail) {
	ctx, cancel := context.WithDeadline(ctx, job.expires)
	defer cancel()
	req := &pb.CompleteRunRequest{
		MachineId: reg.machineID, RunId: job.spec.GetRunId(), LeaseEpoch: job.epoch,
		TerminalState: pb.RunState_RUN_STATE_FAILED, CleanupState: pb.CleanupState_CLEANUP_STATE_CONFIRMED,
		Failure: failure, CompletedAt: timestamppb.Now(),
	}
	stored, lookupErr := t.store.GetRun(ctx, req.GetRunId())
	req.NoEventStream = errors.Is(lookupErr, spi.ErrRunNotFound) || (lookupErr == nil && stored.LeaseEpoch != job.epoch)
	for attempt := range 3 {
		p.mu.Lock()
		superseded := p.starts[req.GetRunId()] != job
		p.mu.Unlock()
		if superseded || ctx.Err() != nil {
			return
		}
		callCtx, stop := context.WithTimeout(ctx, 2*time.Second)
		resp, err := reg.client.CompleteRun(callCtx, connect.NewRequest(req))
		stop()
		if err == nil && (resp.Msg.GetFenced() || resp.Msg.GetAccepted()) {
			return
		}
		if (err != nil && permanentRejection(err, 0)) || attempt == 2 || waitFor(ctx, 200*time.Millisecond, nil) != nil {
			break
		}
	}
	t.logger.Warn("could not report assigned run start failure", "run_id", req.GetRunId(), "epoch", job.epoch, "code", failure.GetCode())
}
