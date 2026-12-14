package core

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strings"

	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
)

var (
	ErrInvalidSessionRequest = errors.New("invalid session request")
	ErrRuntimeNotRegistered  = errors.New("runtime is not registered")
	ErrForkRunIDInUse        = errors.New("fork run_id already exists")
)

func (k *Kernel) ListRuntimeSessions(ctx context.Context, req *agentdv1.ListRuntimeSessionsRequest) (*agentdv1.ListRuntimeSessionsResponse, error) {
	runtimeID := req.GetRuntimeId()
	if strings.TrimSpace(runtimeID) == "" {
		return nil, fmt.Errorf("%w: runtime_id is required", ErrInvalidSessionRequest)
	}
	driver, ok := k.runtimes.Get(runtimeID)
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrRuntimeNotRegistered, runtimeID)
	}
	lister, ok := driver.(spi.SessionLister)
	if !ok {
		return nil, unsupportedSessionOption("agentd runtime driver does not implement listing native sessions")
	}

	limit := int(req.GetLimit())
	if limit <= 0 {
		limit = 50
	}
	limit = min(limit, 256)
	sessions, next, err := lister.ListSessions(ctx, req.GetWorkdir(), limit, req.GetCursor())
	if err != nil {
		return nil, err
	}
	page := &agentdv1.ListRuntimeSessionsResponse{NextCursor: next}
	for _, session := range sessions {
		if session == nil {
			continue
		}
		if session.GetRuntimeId() == "" {
			session = proto.CloneOf(session)
			session.RuntimeId = runtimeID
		}
		page.Sessions = append(page.Sessions, session)
	}
	return page, nil
}

func (k *Kernel) ForkRun(ctx context.Context, sourceRunID string, overrideSpec *agentdv1.RunSpec, idempotencyKey ...string) (*agentdv1.ForkRunResponse, error) {
	if strings.TrimSpace(sourceRunID) == "" {
		return nil, fmt.Errorf("%w: source_run_id is required", ErrInvalidSessionRequest)
	}
	if overrideSpec.GetRunId() == sourceRunID {
		return nil, fmt.Errorf("%w: fork run_id must differ from source_run_id", ErrInvalidSessionRequest)
	}
	rec, err := k.store.GetRun(ctx, sourceRunID)
	if err != nil {
		return nil, err
	}
	if rec.NativeSessionHandle == "" {
		return nil, unsupportedSessionOption("source run has no native session handle to fork")
	}
	source, err := k.getRunSummary(ctx, rec)
	if err != nil {
		return nil, err
	}
	if id := overrideSpec.GetRuntimeId(); id != "" && id != source.GetRuntimeId() {
		return nil, unsupportedSessionOption("cannot fork a native session across runtimes")
	}

	if anchor := overrideSpec.GetForkAnchor(); anchor != "" {
		if err := k.requireForkAnchor(ctx, source, anchor); err != nil {
			return nil, err
		}
	}
	spec := &agentdv1.RunSpec{}
	if overrideSpec != nil {
		spec = proto.CloneOf(overrideSpec)
	}
	spec.RuntimeId = source.GetRuntimeId()
	if spec.GetModel() == "" {
		spec.Model = source.GetModel()
	}
	if spec.GetWorkspace() == nil {
		spec.Workspace, err = forkWorkspace(rec.Workdir, source.GetWorkspaceSummary())
		if err != nil {
			return nil, err
		}
	}
	if spec.GetSessionId() == source.GetSessionId() {
		spec.SessionId = ""
	}
	spec.NativeSessionHandle = source.GetNativeSessionHandle()
	spec.ForkSession = true

	correlation := maps.Clone(source.GetCorrelationRef())
	if correlation == nil && len(spec.GetCorrelationRef()) > 0 {
		correlation = make(map[string]string, len(spec.GetCorrelationRef()))
	}
	maps.Copy(correlation, spec.GetCorrelationRef())
	spec.CorrelationRef = correlation

	metadata := make(map[string]string, len(source.GetMetadata())+len(spec.GetMetadata())+2)
	maps.Copy(metadata, source.GetMetadata())
	maps.Copy(metadata, spec.GetMetadata())
	if _, ok := metadata["forked_from_run_id"]; !ok {
		metadata["forked_from_run_id"] = sourceRunID
	}
	metadata["parent_run_id"] = sourceRunID
	spec.Metadata = metadata

	started, err := k.startRun(ctx, spec, 0, "fork:"+sourceRunID, idempotencyKey...)
	if err != nil {
		return nil, err
	}
	return &agentdv1.ForkRunResponse{
		RunId: started.GetRunId(), SessionId: started.GetSessionId(), StreamId: started.GetStreamId(),
		State: started.GetState(), SourceNativeSessionHandle: source.GetNativeSessionHandle(),
	}, nil
}

// Match against this Run's committed root turns only. A live source may
// continue writing, so stop at the cursor read with its summary.
func (k *Kernel) requireForkAnchor(ctx context.Context, source *agentdv1.RunSummary, anchor string) error {
	var after uint64
	for after < source.GetLatestSeq() {
		if err := ctx.Err(); err != nil {
			return err
		}
		rows, err := k.store.ListRecordsAfter(ctx, source.GetStreamId(), after, 128)
		if err != nil {
			return err
		}
		prev := after
		for _, rec := range rows {
			if rec.GetSeq() > source.GetLatestSeq() {
				break
			}
			after = rec.GetSeq()
			ctrl := rec.GetControlEvent()
			if len(rec.GetAgentPath()) == 0 && ctrl.GetKind() == agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED && ctrl.GetForkAnchor() == anchor && ctrl.GetRunState() == agentdv1.RunState_RUN_STATE_SUCCEEDED {
				return nil
			}
		}
		if after <= prev {
			break
		}
	}
	return fmt.Errorf("%w: fork_anchor not found in completed root turns of source run", ErrInvalidSessionRequest)
}

func forkWorkspace(workdir string, source *agentdv1.WorkspaceSummary) (*agentdv1.WorkspaceSpec, error) {
	if workdir == "" || source == nil {
		return nil, nil
	}
	switch source.GetMode() {
	case localDir:
		return &agentdv1.WorkspaceSpec{Mode: localDir, LocalPath: workdir}, nil
	case agentdv1.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE:
		if source.GetRepoUrl() != "" {
			return &agentdv1.WorkspaceSpec{Mode: source.GetMode(), RepoUrl: source.GetRepoUrl(), BaseRef: source.GetBaseRef()}, nil
		}
		// A local worktree can serve as the Git source for a separate checkout.
		// The provider revalidates the path and uses the source's committed HEAD.
		return &agentdv1.WorkspaceSpec{Mode: source.GetMode(), LocalPath: workdir, BaseRef: "HEAD"}, nil
	default:
		return nil, unsupportedSessionOption("source workspace requires an explicit workspace override to fork")
	}
}

func (k *Kernel) checkForkCapability(ctx context.Context, spec *agentdv1.RunSpec) error {
	if spec.GetNativeSessionHandle() == "" {
		return unsupportedSessionOption("native_session_handle is required to fork")
	}
	driver, ok := k.runtimes.Get(spec.GetRuntimeId())
	if !ok {
		return fmt.Errorf("%w: %q", ErrRuntimeNotRegistered, spec.GetRuntimeId())
	}
	desc, err := driver.Probe(ctx, agentdv1.ProbeLevel_PROBE_LEVEL_LOCAL)
	if err != nil {
		return fmt.Errorf("probe runtime fork capability: %w", err)
	}
	checkAnchor := func(caps *agentdv1.RuntimeCapabilities) error {
		if spec.GetForkAnchor() != "" && !caps.GetSupportsForkAnchor() {
			return unsupportedSessionOption("runtime does not support fork_anchor")
		}
		return nil
	}
	if desc.GetCapabilities().GetSupportsFork() {
		return checkAnchor(desc.GetCapabilities())
	}
	if desc.GetCapabilities().GetRefusedOptions()["fork_session"] == "" {
		deep, err := driver.Probe(ctx, agentdv1.ProbeLevel_PROBE_LEVEL_ACCOUNT)
		if err != nil {
			return fmt.Errorf("probe runtime fork capability: %w", err)
		}
		if deep.GetCapabilities().GetSupportsFork() {
			return checkAnchor(deep.GetCapabilities())
		}
	}
	return unsupportedSessionOption("runtime does not support forking native sessions")
}

func unsupportedSessionOption(message string) *PolicyError {
	return &PolicyError{Code: agentdv1.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, Message: message}
}
