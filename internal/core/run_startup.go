package core

import (
	"context"
	"errors"
	"fmt"
	"time"

	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func (k *Kernel) launchRun(ctx context.Context, spec *agentdv1.RunSpec, leaseEpoch int64, previous spi.RunRecord, found bool, policy HybridPolicy, guard *agentdv1.PolicyGuardrails, redactor *Redactor, provider spi.WorkspaceProvider, lease *workspaceLease, schema *outputSchema) (response *agentdv1.StartRunResponse, err error) {
	defer func() {
		if err != nil {
			lease.release()
		}
	}()
	if err := k.reserveRun(ctx, spec.GetRunId(), originForEpoch(leaseEpoch), policy); err != nil {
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

func (k *Kernel) openRun(ctx context.Context, spec *agentdv1.RunSpec, leaseEpoch int64, previousStream string, policy HybridPolicy, guard *agentdv1.PolicyGuardrails, redactor *Redactor, provider spi.WorkspaceProvider, lease *workspaceLease, schema *outputSchema) (*agentdv1.StartRunResponse, error) {
	drv, ok := k.runtimes.Get(spec.GetRuntimeId())
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrRuntimeNotRegistered, spec.GetRuntimeId())
	}
	includeWorkspacePatch := spec.GetIncludeWorkspacePatch()
	var prepared spi.PreparedWorkspace
	ownsWorkspace := false
	snapshot := workspaceSnapshotPolicy(spec, guard)
	if provider != nil {
		var err error
		prepared, err = k.prepareRunWorkspace(ctx, spec, provider, lease, originForEpoch(leaseEpoch), policy, guard, redactor)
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
		if lease.tryAcquire(prepared.WriteConflictKey) != nil {
			return nil, workspaceBusyError(prepared.WriteConflictKey)
		}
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

	skills, skillCachePaths, err := k.storage.skills.materializeRunSkills(ctx, spec.GetSkills(), guard, redactor)
	ownsSkills := skills != nil
	defer func() {
		if ownsSkills {
			k.cleanupSkills(ctx, skills)
		}
	}()
	if err != nil {
		var rejected *PolicyError
		if errors.As(err, &rejected) {
			return nil, &PolicyError{Code: rejected.Code, Message: scrub(redactor, rejected.Message)}
		}
		return nil, fmt.Errorf("%w: %w", ErrWorkspacePrecondition, scrubAgentOpenError(redactor, err))
	}

	if err := k.trackSkills(ctx, spec, skills); err != nil {
		return nil, fmt.Errorf("record skill projection: %w", err)
	}

	_, perRunWorkspace := provider.(spi.RunWorkspaceProvider)
	sess, warm, reused, err := k.openRuntime(ctx, drv, spi.OpenRequest{
		Spec:                            specWithProjectedSkills(spec),
		ResolvedWorkdir:                 prepared.Path,
		Host:                            &sessionHost{redactor: redactor, bus: k.bus},
		HostManagesInteractionDeadlines: true,
		Skills:                          skills,
		ScratchDir:                      k.scratchDir(),
		SessionStoreDir:                 k.sessionStoreDir(),
	}, originForEpoch(leaseEpoch), !perRunWorkspace && !prepared.ManagedWT)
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
		_, finishErr := k.persistTerminal(persistCtx, record, report, 0, false)
		return nil, errors.Join(fmt.Errorf("persist run hybrid metadata: %w", err), finishErr)
	}

	ar := &activeRun{
		scopeToken: scopeToken, broker: broker, skills: skills, skillCachePaths: skillCachePaths, warm: warm,
		appliedSkills: meta.AppliedSkills, workspaceSummary: meta.WorkspaceSummary,
		includeWorkspacePatch: includeWorkspacePatch,
		outputSchema:          schema, strictOutputSchema: spec.GetStrictOutputSchema(),
		watchdog: runWatchdog{
			idle:           time.Duration(spec.GetIdleTimeoutSeconds()) * time.Second,
			toolIdle:       time.Duration(spec.GetToolIdleTimeoutSeconds()) * time.Second,
			interactionTTL: time.Duration(spec.GetInteractionTimeoutSeconds()) * time.Second,
			lastRecord:     started, changed: make(chan struct{}, 1), resolved: make(chan struct{}, 1),
		},
		snapshotBeforeCleanup: snapshot, closeAfterTurn: spec.GetCloseAfterTurn(),
		runID: record.RunID, sessionID: record.SessionID, runtimeID: record.RuntimeID,
		streamID: streamID, leaseEpoch: leaseEpoch, origin: meta.Origin, record: record,
		session: sess, workspace: provider, prepared: prepared, workspaceLease: lease,
		hookContext: runHookContext(spec, meta.Origin), redactor: redactor, stop: make(chan struct{}), done: make(chan struct{}),
	}
	ownsSkills = false
	ar.hookContext.StreamId = streamID
	if duration := spec.GetMaxDurationSeconds(); duration > 0 {
		ar.deadline = started.Add(time.Duration(duration) * time.Second)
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
