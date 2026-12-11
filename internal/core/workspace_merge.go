package core

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
)

type workspaceMergeReceipts interface {
	GetWorkspaceMergeReceipt(ctx context.Context, key string) (string, *pb.ApplyWorkspaceMergeResponse, error)
	SaveWorkspaceMergeReceipt(ctx context.Context, key, fingerprint string, response *pb.ApplyWorkspaceMergeResponse) error
}

func (k *Kernel) CheckMergeWorkspaces(ctx context.Context, req *pb.CheckMergeWorkspacesRequest) (*pb.CheckMergeWorkspacesResponse, error) {
	return k.changes.checkMerge(ctx, req)
}

func (w *workspaceChanges) checkMerge(ctx context.Context, req *pb.CheckMergeWorkspacesRequest) (*pb.CheckMergeWorkspacesResponse, error) {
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
		provider, rec, _, err := w.resolve(ctx, id)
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
		redactors = append(redactors, w.redactor(id))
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

func (k *Kernel) ApplyWorkspaceMerge(ctx context.Context, req *pb.ApplyWorkspaceMergeRequest) (*pb.ApplyWorkspaceMergeResponse, error) {
	return k.changes.applyMerge(ctx, req)
}

func (w *workspaceChanges) applyMerge(ctx context.Context, req *pb.ApplyWorkspaceMergeRequest) (*pb.ApplyWorkspaceMergeResponse, error) {
	if strings.TrimSpace(req.GetExpectedMergedTreeSha()) == "" || len(req.GetRunIds()) == 0 {
		return nil, fmt.Errorf("%w: run_ids and expected_merged_tree_sha are required", ErrInvalidSessionRequest)
	}
	w.mergeMu.Lock()
	defer w.mergeMu.Unlock()
	var key, fingerprint string
	if req.GetIdempotencyKey() != "" {
		key = keyedRunID("merge", req.GetIdempotencyKey())
		fingerprint = fmt.Sprintf("%x", requestFingerprint(req))
		previous, response, err := w.receipts.GetWorkspaceMergeReceipt(ctx, key)
		if err != nil {
			return nil, err
		}
		if response != nil {
			if previous != fingerprint {
				return nil, ErrIdempotencyConflict
			}
			return response, nil
		}
	}

	var applier spi.WorkspaceMergeApplier
	var providerName string
	seen := make(map[string]struct{}, len(req.GetRunIds()))
	dirs := make([]string, 0, len(req.GetRunIds()))
	redactors := make([]*Redactor, 0, len(req.GetRunIds()))
	for _, id := range req.GetRunIds() {
		_, duplicate := seen[id]
		if strings.TrimSpace(id) == "" || duplicate {
			return nil, fmt.Errorf("%w: run_ids must be nonempty and unique", ErrInvalidSessionRequest)
		}
		seen[id] = struct{}{}
		provider, rec, _, err := w.resolve(ctx, id)
		if err != nil {
			return nil, err
		}
		candidate, ok := provider.(spi.WorkspaceMergeApplier)
		if !ok {
			return nil, unsupportedSessionOption("workspace provider does not support merge application")
		}
		if applier != nil && provider.Name() != providerName {
			return nil, fmt.Errorf("%w: runs must use the same workspace provider", ErrInvalidSessionRequest)
		}
		applier, providerName = candidate, provider.Name()
		dirs = append(dirs, rec.Workdir)
		redactors = append(redactors, w.redactor(id))
	}
	result, err := applier.ApplyMerge(ctx, dirs, req.GetExpectedMergedTreeSha(), req.GetTargetBaseRef())
	if err != nil {
		for _, r := range redactors {
			err = scrubAgentOpenError(r, err)
		}
		return nil, err
	}
	if result == nil {
		return nil, errors.New("workspace provider returned no merge result")
	}
	result = proto.CloneOf(result)
	for _, r := range redactors {
		scrubHookMessage(r, result.ProtoReflect())
	}
	if key != "" {
		persistCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if err := w.receipts.SaveWorkspaceMergeReceipt(persistCtx, key, fingerprint, result); err != nil {
			return nil, err
		}
	}
	return result, nil
}
