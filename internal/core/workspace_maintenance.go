package core

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
)

var ErrWorkspaceMaintenance = errors.New("workspace maintenance is in progress")

func (k *Kernel) ApplyWorkspaceMerge(ctx context.Context, req *pb.ApplyWorkspaceMergeRequest) (*pb.ApplyWorkspaceMergeResponse, error) {
	if strings.TrimSpace(req.GetExpectedMergedTreeSha()) == "" || len(req.GetRunIds()) == 0 {
		return nil, fmt.Errorf("%w: run_ids and expected_merged_tree_sha are required", ErrInvalidSessionRequest)
	}
	k.mergeMu.Lock()
	defer k.mergeMu.Unlock()
	var key, fingerprint string
	if req.GetIdempotencyKey() != "" {
		key = keyedRunID("merge", req.GetIdempotencyKey())
		fingerprint = fmt.Sprintf("%x", requestFingerprint(req))
		previous, response, err := k.store.GetWorkspaceMergeReceipt(ctx, key)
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
		provider, rec, _, err := k.resolveRunWorkspace(ctx, id)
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
		redactors = append(redactors, k.workspaceRedactor(id))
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
		if err := k.store.SaveWorkspaceMergeReceipt(persistCtx, key, fingerprint, result); err != nil {
			return nil, err
		}
	}
	return result, nil
}

func (k *Kernel) RunGC(ctx context.Context, req *pb.RunGCRequest) (*pb.RunGCResponse, error) {
	seconds := req.GetOlderThanSeconds()
	if seconds <= 0 || seconds > math.MaxInt64/int64(time.Second) {
		return nil, fmt.Errorf("%w: older_than_seconds must be a positive duration", ErrInvalidSessionRequest)
	}
	k.admission.Lock()
	if k.stopping || k.pruning || len(k.startups) > 0 {
		k.admission.Unlock()
		return nil, ErrWorkspaceMaintenance
	}
	k.pruning = true
	k.wg.Add(1)
	k.admission.Unlock()
	defer func() {
		k.admission.Lock()
		k.pruning = false
		k.admission.Unlock()
		k.wg.Done()
	}()
	k.mergeMu.Lock()
	defer k.mergeMu.Unlock()
	age := time.Duration(seconds) * time.Second
	cutoff := time.Now().Add(-age)
	const limit = 1000
	result := &pb.RunGCResponse{}
	runs, records, err := k.store.PruneExpiredTerminalRuns(ctx, cutoff, req.GetDryRun(), limit)
	if err != nil {
		return nil, err
	}
	result.DeletedRuns, result.DeletedRecords = runs, records
	if runs == limit {
		result.Warnings = append(result.Warnings, "run GC reached the batch limit")
	}
	if !req.GetPruneWorktrees() || k.workspaces == nil {
		return result, nil
	}
	const pathLimit = 10000
	dirs, err := k.store.ListActiveWorkdirs(ctx, pathLimit)
	if err != nil {
		return nil, err
	}
	if len(dirs) == pathLimit {
		result.Warnings = append(result.Warnings, "active workspace list reached its limit")
		return result, nil
	}
	active := make(map[string]struct{}, len(dirs))
	for _, dir := range dirs {
		active[dir] = struct{}{}
	}
	k.mu.RLock()
	for ar := range k.pumps {
		if ar.record.Workdir != "" {
			active[ar.record.Workdir] = struct{}{}
		}
	}
	k.mu.RUnlock()
	for _, name := range k.workspaces.Names() {
		provider, err := k.workspaces.Resolve(&pb.WorkspaceSpec{PluginDriver: name})
		if err != nil {
			return nil, err
		}
		if pruner, ok := provider.(spi.WorkspacePruner); ok {
			n, bytes, warnings, err := pruner.PruneOrphans(ctx, active, age, req.GetDryRun())
			result.PrunedWorktrees += n
			result.FreedBytes += bytes
			result.Warnings = append(result.Warnings, warnings...)
			if err != nil {
				result.Warnings = append(result.Warnings, "workspace pruning failed for "+name)
			}
		}
	}
	return result, nil
}
