package core

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
)

const maxDiffPatchBytes = 1 << 20

var ErrWorkspacePrecondition = errors.New("workspace precondition failed")

func (k *Kernel) workspaceRedactor(runID string) *Redactor {
	if ar := k.activeRun(runID); ar != nil {
		return ar.redactor
	}
	return k.newRedactor()
}

func (k *Kernel) resolveRunWorkspace(ctx context.Context, runID string) (spi.WorkspaceProvider, spi.RunRecord, spi.RunHybridMeta, error) {
	rec, err := k.store.GetRun(ctx, runID)
	if err != nil {
		return nil, rec, spi.RunHybridMeta{}, err
	}
	meta, _, err := k.runHybridMeta(ctx, rec)
	if err != nil {
		return nil, rec, meta, err
	}
	summary := meta.WorkspaceSummary
	if k.workspaces == nil || summary == nil || rec.Workdir == "" {
		return nil, rec, meta, unsupportedSessionOption("run has no available workspace")
	}
	provider, err := k.workspaces.Resolve(&pb.WorkspaceSpec{PluginDriver: summary.GetDriver(), Mode: summary.GetMode()})
	if err != nil {
		return nil, rec, meta, unsupportedSessionOption("workspace provider is unavailable")
	}
	return provider, rec, meta, nil
}

func (k *Kernel) ScopedRunDiff(ctx context.Context, principal ScopedRunPrincipal, req *pb.GetRunDiffRequest) (*pb.GetRunDiffResponse, error) {
	lock := k.runLock(req.GetRunId())
	lock.Lock()
	defer lock.Unlock()
	if _, err := k.scopedTarget(ctx, principal, req.GetRunId()); err != nil {
		return nil, err
	}
	target := k.activeRun(req.GetRunId())
	if req.GetIncludePatch() && target == nil {
		return nil, policyRejected("patches are unavailable for inactive runs")
	}
	return k.GetRunDiff(ctx, req)
}

func (k *Kernel) GetRunDiff(ctx context.Context, req *pb.GetRunDiffRequest) (*pb.GetRunDiffResponse, error) {
	id := req.GetRunId()
	if strings.TrimSpace(id) == "" || req.GetMaxPatchBytes() < 0 {
		return nil, fmt.Errorf("%w: run_id and nonnegative max_patch_bytes are required", ErrInvalidSessionRequest)
	}
	provider, rec, meta, err := k.resolveRunWorkspace(ctx, id)
	if err != nil {
		return nil, err
	}
	differ, ok := provider.(spi.WorkspaceDiffer)
	if !ok {
		return nil, unsupportedSessionOption("workspace provider does not support diff")
	}
	limit := int(req.GetMaxPatchBytes())
	if limit == 0 {
		limit = 64 << 10
	}
	limit = min(limit, maxDiffPatchBytes)
	redactor := k.workspaceRedactor(id)
	result, err := differ.Diff(ctx, rec.Workdir, req.GetIncludePatch(), 8*maxDiffPatchBytes)
	// A reload may register a new secret while a provider operation is in flight.
	k.seedGlobalSecrets(redactor)
	if err != nil {
		return nil, errors.New(scrub(redactor, err.Error()))
	}
	if result == nil {
		return nil, errors.New("workspace provider returned no diff")
	}
	result = proto.CloneOf(result)
	result.RunId, result.WorkspaceDriver = id, scrub(redactor, provider.Name())
	result.ShadowGit = result.GetShadowGit() || meta.WorkspaceSummary.GetShadowGit()
	if result.GetBaseSha() == "" {
		result.BaseSha = meta.WorkspaceSummary.GetBaseSha()
	}
	result.BaseSha = scrub(redactor, result.BaseSha)
	result.HeadSha = scrub(redactor, result.HeadSha)
	result.Branch = scrub(redactor, result.Branch)
	if !req.GetIncludePatch() {
		result.Patch, result.PatchTruncated = "", false
	} else {
		if result.PatchTruncated {
			result.Patch = ""
		}
		result.Patch = strings.ToValidUTF8(scrub(redactor, result.Patch), "")
		if len(result.Patch) > limit {
			for !utf8.RuneStart(result.Patch[limit]) {
				limit--
			}
			result.Patch, result.PatchTruncated = result.Patch[:limit], true
		}
	}
	for _, file := range result.GetFiles() {
		if file != nil {
			file.Path, file.Status = scrub(redactor, file.Path), scrub(redactor, file.Status)
		}
	}
	return result, nil
}

func (k *Kernel) CheckMergeWorkspaces(ctx context.Context, req *pb.CheckMergeWorkspacesRequest) (*pb.CheckMergeWorkspacesResponse, error) {
	ids := req.GetRunIds()
	if len(ids) == 0 {
		return nil, fmt.Errorf("%w: run_ids are required", ErrInvalidSessionRequest)
	}
	seen := make(map[string]bool, len(ids))
	for _, id := range ids {
		if strings.TrimSpace(id) == "" || seen[id] {
			return nil, fmt.Errorf("%w: run_ids must be nonempty and unique", ErrInvalidSessionRequest)
		}
		seen[id] = true
	}
	var merger spi.WorkspaceMerger
	var providerName string
	dirs := make([]string, 0, len(ids))
	redactors := make([]*Redactor, 0, len(ids))
	for _, id := range ids {
		provider, rec, _, err := k.resolveRunWorkspace(ctx, id)
		if err != nil {
			return nil, err
		}
		candidate, ok := provider.(spi.WorkspaceMerger)
		if !ok {
			return nil, unsupportedSessionOption("workspace provider does not support merge checks")
		}
		if merger != nil && provider.Name() != providerName {
			return nil, fmt.Errorf("%w: runs must use the same workspace provider", ErrInvalidSessionRequest)
		}
		merger, providerName = candidate, provider.Name()
		dirs = append(dirs, rec.Workdir)
		redactors = append(redactors, k.workspaceRedactor(id))
	}
	result, err := merger.CheckMerge(ctx, dirs, req.GetTargetBaseRef(), req.GetApplyToLocalPath())
	if err != nil {
		message := err.Error()
		for _, r := range redactors {
			message = scrub(r, message)
		}
		return nil, errors.New(message)
	}
	if result == nil {
		return nil, errors.New("workspace provider returned no merge result")
	}
	result = proto.CloneOf(result)
	for _, r := range redactors {
		result.Message, result.MergedTreeSha = scrub(r, result.Message), scrub(r, result.MergedTreeSha)
		scrubStrings(r, result.ConflictFiles)
		scrubStrings(r, result.ChangedFiles)
		for _, detail := range result.Conflicts {
			if detail != nil {
				detail.Path, detail.Reason = scrub(r, detail.Path), scrub(r, detail.Reason)
			}
		}
	}
	return result, nil
}

func boundedSiblingLimit(limit int) int {
	if limit <= 0 {
		return 50
	}
	return min(limit, 256)
}

func (k *Kernel) ListSiblingRuns(ctx context.Context, req *pb.ListSiblingRunsRequest) (*pb.ListSiblingRunsResponse, error) {
	id, group := req.GetRunId(), req.GetWorkspaceGroup()
	if id != "" {
		rec, err := k.store.GetRun(ctx, id)
		if err != nil {
			return nil, err
		}
		meta, _, err := k.runHybridMeta(ctx, rec)
		if err != nil {
			return nil, err
		}
		if group != "" && group != meta.WorkspaceGroup {
			return nil, fmt.Errorf("%w: run_id does not belong to workspace_group", ErrInvalidSessionRequest)
		}
		group = meta.WorkspaceGroup
	}
	if strings.TrimSpace(group) == "" {
		return nil, fmt.Errorf("%w: workspace_group or a grouped run_id is required", ErrInvalidSessionRequest)
	}
	limit := boundedSiblingLimit(int(req.GetLimit()))
	siblings, err := k.store.ListRunsByWorkspaceGroup(ctx, group, id, int64(limit+1), req.GetCursor())
	if err != nil {
		return nil, err
	}
	response := &pb.ListSiblingRunsResponse{WorkspaceGroup: group}
	if len(siblings) > limit {
		siblings = siblings[:limit]
		response.Truncated = true
		response.NextCursor = siblings[limit-1].GetRunId()
	}
	for _, sibling := range siblings {
		r := k.workspaceRedactor(sibling.GetRunId())
		sibling.Metadata = scrubLabels(r, sibling.Metadata, true)
		sibling.Branch, sibling.FinalSummary = scrub(r, sibling.Branch), scrub(r, sibling.FinalSummary)
		sibling.BaseSha, sibling.HeadSha = scrub(r, sibling.BaseSha), scrub(r, sibling.HeadSha)
	}
	response.Siblings = siblings
	return response, nil
}
