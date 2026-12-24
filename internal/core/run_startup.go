package core

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func (k *Kernel) launchRun(ctx context.Context, spec *agentdv1.RunSpec, leaseEpoch int64, previous spi.RunRecord, found bool, policy HybridPolicy, guard *agentdv1.PolicyGuardrails, redactor *Redactor, provider spi.WorkspaceProvider, lease *workspaceLease, schema *outputSchema) (response *agentdv1.StartRunResponse, err error) {
	defer func() {
		if err != nil {
			lease.release()
		}
	}()
	if err := k.reserveRun(ctx, spec.GetRunId(), originForEpoch(leaseEpoch)); err != nil {
		return nil, err
	}
	defer func() {
		k.mu.Lock()
		delete(k.openingRuns, spec.GetRunId())
		k.mu.Unlock()
	}()
	if found {
		if err := k.fenceStoredRun(ctx, previous); err != nil {
			return nil, err
		}
	}
	return k.openRun(ctx, spec, leaseEpoch, previous.StreamID, policy, guard, redactor, provider, lease, schema)
}

// A failed launch must leave the previous turn's inventory and files intact.
// The write lease excludes other writers during startup. An untracked path
// (including one left by an interrupted prepare) stays discoverable by GC.
func (k *Kernel) stageSessionWorkspace(ctx context.Context, sessionID string, prepared spi.PreparedWorkspace, snapshot snapshotCleanupConfig) error {
	current, err := k.store.GetManagedArtifact(ctx, pathArtifactID(artifactWorktree, prepared.Path))
	switch {
	case errors.Is(err, spi.ErrManagedArtifactNotFound), err == nil && current.Status == artifactCleaned:
		return k.trackWorktree(ctx, "", sessionID, prepared, artifactOrphan, snapshot)
	case err != nil:
		return err
	case !current.Managed || current.Kind != artifactWorktree || current.Path != prepared.Path ||
		current.SessionID != sessionID || current.Driver != prepared.Driver:
		return fmt.Errorf("%w: session workspace belongs to another owner", ErrWorkspacePrecondition)
	}
	return nil
}

func (k *Kernel) openRun(ctx context.Context, spec *agentdv1.RunSpec, leaseEpoch int64, previousStream string, policy HybridPolicy, guard *agentdv1.PolicyGuardrails, redactor *Redactor, provider spi.WorkspaceProvider, lease *workspaceLease, schema *outputSchema) (*agentdv1.StartRunResponse, error) {
	drv, ok := k.runtimes.Get(spec.GetRuntimeId())
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrRuntimeNotRegistered, spec.GetRuntimeId())
	}
	_, activeBundle := k.hybridSnapshot()
	k.applySandboxBundleDefaults(spec, activeBundle, provider)
	if err := checkSandboxPolicy(spec, drv, provider, originForEpoch(leaseEpoch), guard); err != nil {
		return nil, err
	}
	if tier := spec.GetServiceTier(); tier != "" || spec.GetRequireWorkspaceWrite() {
		if tier != "" && tier != "priority" {
			return nil, fmt.Errorf("%w: invalid service tier", ErrInvalidSessionRequest)
		}
		desc, err := drv.Probe(ctx, agentdv1.ProbeLevel_PROBE_LEVEL_LOCAL)
		if err != nil {
			return nil, fmt.Errorf("probe runtime options: %w", err)
		}
		if spec.GetRequireWorkspaceWrite() && !desc.GetCapabilities().GetSupportsWorkspaceWrite() {
			return nil, unsupportedSessionOption("runtime cannot confirm workspace-write")
		}
		if tier != "" && !desc.GetCapabilities().GetSupportsPriority() {
			return nil, fmt.Errorf("%w: runtime does not support priority service", ErrInvalidSessionRequest)
		}
	}
	includeWorkspacePatch := spec.GetIncludeWorkspacePatch()
	var prepared spi.PreparedWorkspace
	var ownsWorkspace, pendingSession bool
	var sandboxStaging spi.SandboxStagingPaths
	var sandboxStagingDir string
	ownsSandboxStaging := false
	defer func() {
		if ownsSandboxStaging && sandboxStagingDir != "" {
			_ = os.RemoveAll(sandboxStagingDir)
		}
	}()
	var skills *spi.MaterializedSkills
	var skillCachePaths []string
	ownsSkills := false
	defer func() {
		if ownsSkills {
			k.cleanupSkills(ctx, skills)
		}
	}()
	sandboxed := isSandboxProvider(provider)
	if sandboxed {
		var err error
		sandboxStaging, sandboxStagingDir, err = k.prepareSandboxStaging(spec, guard)
		if err != nil {
			return nil, err
		}
		ownsSandboxStaging = true
		skills, skillCachePaths, err = k.storage.skills.materializeRunSkillsIn(ctx, spec.GetSkills(), sandboxStaging.SkillsDir, guard, redactor)
		if err != nil {
			var rejected *PolicyError
			if errors.As(err, &rejected) {
				return nil, &PolicyError{Code: rejected.Code, Message: scrub(redactor, rejected.Message)}
			}
			return nil, fmt.Errorf("%w: %w", ErrWorkspacePrecondition, scrubAgentOpenError(redactor, err))
		}
		ownsSkills = skills != nil
	}
	snapshot := workspaceSnapshotPolicy(spec, guard)
	if provider != nil {
		prepCtx := ctx
		if sandboxed {
			prepCtx = spi.WithSandboxStaging(ctx, sandboxStaging)
		}
		var err error
		prepared, err = k.prepareRunWorkspace(prepCtx, spec, provider, lease, originForEpoch(leaseEpoch), policy, guard, redactor)
		if err != nil {
			return nil, err
		}
		_, sessionKeyed := provider.(spi.WorkspaceSessionWriteKeyer)
		pendingSession = (sessionKeyed || spec.GetWorkspace().GetResumeManagedWorktree()) && prepared.ManagedWT && spec.GetWorkspace().GetReuseExistingWorktree()
		ownsWorkspace = !pendingSession
		defer func() {
			if ownsWorkspace {
				record := spi.RunRecord{RunID: spec.GetRunId(), SessionID: spec.GetSessionId(), Workdir: prepared.Path}
				k.cleanupWorkspace(ctx, provider, record, prepared, agentdv1.RunState_RUN_STATE_FAILED, snapshot, redactor)
			}
		}()
		if lease.tryAcquire(prepared.WriteConflictKey) != nil {
			// An automatically selected path can resolve to an existing
			// managed worktree. Only its holder may apply a cleanup policy.
			// Other providers still need to release per-run resources.
			ownsWorkspace = !prepared.ManagedWT
			return nil, workspaceBusyError(prepared.WriteConflictKey)
		}
		if spec.GetWorkspace().GetResumeManagedWorktree() {
			if err := k.checkRetainedWorktree(ctx, spec, prepared); err != nil {
				return nil, err
			}
		}
		if pendingSession {
			// A directory already exists. Finish recording it even when the
			// request is cancelled between Prepare and this handoff.
			inventoryCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			err = k.stageSessionWorkspace(inventoryCtx, spec.GetSessionId(), prepared, snapshot)
			cancel()
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
		} else {
			err = k.trackWorktree(ctx, spec.GetRunId(), spec.GetSessionId(), prepared, artifactActive, snapshot)
		}
		if err != nil {
			return nil, fmt.Errorf("record managed workspace: %w", err)
		}
		if err := k.afterWorkspacePrepare(ctx, spec, prepared, originForEpoch(leaseEpoch), redactor); err != nil {
			return nil, err
		}
	}

	if spec.GetPriorContext() != "" && (!prepared.ManagedWT || prepared.Path == "") {
		return nil, unsupportedSessionOption("prior_context requires a managed workspace")
	}
	if spec.GetRequireWorkspaceWrite() && (!prepared.ManagedWT || prepared.Path == "") {
		return nil, unsupportedSessionOption("workspace-write requires a managed workspace")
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

	if !sandboxed {
		skills, skillCachePaths, err = k.storage.skills.materializeRunSkills(ctx, spec.GetSkills(), guard, redactor)
		ownsSkills = skills != nil
		if err != nil {
			var rejected *PolicyError
			if errors.As(err, &rejected) {
				return nil, &PolicyError{Code: rejected.Code, Message: scrub(redactor, rejected.Message)}
			}
			return nil, fmt.Errorf("%w: %w", ErrWorkspacePrecondition, scrubAgentOpenError(redactor, err))
		}
	}

	if err := k.trackSkills(ctx, spec, skills); err != nil {
		return nil, fmt.Errorf("record skill projection: %w", err)
	}

	_, perRunWorkspace := provider.(spi.RunWorkspaceProvider)
	scratchDir := k.scratchDir()
	sessionStoreDir := k.sessionStoreDir()
	if sandboxed {
		scratchDir = sandboxStaging.ConfigDir
		sessionStoreDir = sandboxStaging.SessionDir
	}
	request := spi.OpenRequest{
		Spec:                            driverInputSpec(specWithProjectedSkills(spec)),
		ResolvedWorkdir:                 prepared.Path,
		Host:                            &sessionHost{redactor: redactor, bus: k.bus},
		Sandbox:                         prepared.Sandbox,
		HostManagesInteractionDeadlines: true,
		Skills:                          skills,
		ScratchDir:                      scratchDir,
		SessionStoreDir:                 sessionStoreDir,
	}
	origin := originForEpoch(leaseEpoch)
	sess, err := k.openPrepared(ctx, drv, request, origin)
	usedPrepared := sess != nil
	var warm *warmSession
	var reused bool
	if !usedPrepared && err == nil {
		sess, warm, reused, err = k.openRuntime(ctx, drv, request, origin, !perRunWorkspace && !prepared.ManagedWT)
	}
	if err != nil {
		return nil, runtimeOpenError(redactor, err)
	}

	if reused {
		k.cleanupSkills(ctx, skills)
		skills = warm.skills
		if err := k.trackSkills(ctx, spec, skills); err != nil {
			k.closeWarm(warm)
			ownsSkills = false
			return nil, fmt.Errorf("record reused skill projection: %w", err)
		}
		ownsSkills = skills != nil
	}
	defer func() {
		if ownsScope && warm != nil {
			closeWarmBridge(warm.bridge)
		}
	}()
	streamID := sess.StreamID()
	if reused || streamID == "" || streamID == previousStream {
		streamID = mustUUIDv7()
	}
	started := time.Now()
	now := started.UTC()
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
		InteractionPolicy: &agentdv1.RunInteractionPolicy{
			WorkspaceWrite:        spec.GetRequireWorkspaceWrite(),
			ServiceTier:           spec.GetServiceTier(),
			ApprovalMode:          scrub(redactor, spec.GetApprovalMode()),
			UserQuestionsMode:     scrub(redactor, spi.EffectiveUserQuestionsMode(spec)),
			UserConfigurationMode: scrub(redactor, spec.GetUserConfigurationMode()),
		},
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
		AppliedSkills:  skills.Receipts(),
	}
	for _, receipt := range meta.AppliedSkills {
		// Only caller-supplied receipt fields can contain credentials.
		receipt.Name = scrub(redactor, receipt.GetName())
		receipt.Version = scrub(redactor, receipt.GetVersion())
	}
	if provider != nil {
		meta.WorkspaceSummary = workspaceSummary(spec.GetWorkspace(), prepared, redactor)
	}
	stage := "run hybrid metadata"
	err = k.store.UpsertRunHybridMeta(ctx, meta)
	if err == nil && pendingSession {
		stage = "session workspace ownership"
		err = k.trackWorktree(ctx, record.RunID, record.SessionID, prepared, artifactActive, snapshot)
	}
	if err != nil {
		cleanup := sess.Close(context.WithoutCancel(ctx), true)
		report := &agentdv1.CompleteRunRequest{
			TerminalState: agentdv1.RunState_RUN_STATE_FAILED, CleanupState: cleanup,
			NativeSessionHandle: record.NativeSessionHandle, CompletedAt: timestamppb.Now(),
			Failure: &agentdv1.FailureDetail{
				Code: agentdv1.FailureCode_FAILURE_CODE_INTERNAL, Message: "failed to persist " + stage,
			},
		}
		persistCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_, finishErr := k.persistTerminal(persistCtx, record, report, 0, false)
		return nil, errors.Join(fmt.Errorf("persist %s: %w", stage, err), finishErr)
	}

	ar := &activeRun{
		scopeToken: scopeToken, broker: broker, skills: skills, skillCachePaths: skillCachePaths, warm: warm,
		sandboxStagingDir: sandboxStagingDir,
		appliedSkills:     meta.AppliedSkills, workspaceSummary: meta.WorkspaceSummary,
		includeWorkspacePatch: includeWorkspacePatch,
		outputSchema:          schema, strictOutputSchema: spec.GetStrictOutputSchema(),
		watchdog: runWatchdog{
			idle:           time.Duration(spec.GetIdleTimeoutSeconds()) * time.Second,
			toolIdle:       time.Duration(spec.GetToolIdleTimeoutSeconds()) * time.Second,
			interactionTTL: time.Duration(spec.GetInteractionTimeoutSeconds()) * time.Second,
			lastRecord:     started, changed: make(chan struct{}, 1), resolved: make(chan struct{}, 1),
		},
		snapshotBeforeCleanup: snapshot, closeAfterTurn: spec.GetCloseAfterTurn(),
		hasModelProvider: spec.GetModelProvider() != nil && !proto.Equal(spec.GetModelProvider(), &agentdv1.ModelProviderConfig{}),
		commandGate:      make(chan struct{}, 1),
		runID:            record.RunID, sessionID: record.SessionID, runtimeID: record.RuntimeID,
		streamID: streamID, leaseEpoch: leaseEpoch, origin: meta.Origin, record: record,
		session: sess, workspace: provider, prepared: prepared, workspaceLease: lease,
		hookContext: runHookContext(spec, meta.Origin), redactor: redactor, stop: make(chan struct{}), done: make(chan struct{}),
	}
	ownsSkills = false
	ownsSandboxStaging = false
	ar.hookContext.StreamId = streamID
	if duration := spec.GetMaxDurationSeconds(); duration > 0 {
		ar.deadline = started.Add(time.Duration(duration) * time.Second)
	}
	input := inputWALRecord(spec.GetInputId(), spec.GetSender(), spec.GetPrompt(), spec.GetInputParts())
	if input != nil {
		ar.turn = turnOpening
		ar.inputs.expectInitial(input, spec, request.Spec.GetPrompt())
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
		UsedPreparedProcess: usedPrepared,
		RunId:               spec.GetRunId(),
		SessionId:           spec.GetSessionId(),
		StreamId:            streamID,
		State:               agentdv1.RunState_RUN_STATE_RUNNING,
	}, nil
}
