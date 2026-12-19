package gitworktree

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

var (
	_ spi.WorkspaceMerger       = (*Provider)(nil)
	_ spi.WorkspaceMergeApplier = (*Provider)(nil)
)

func (p *Provider) CheckMerge(ctx context.Context, workdirs []string, targetBaseRef string, applyToLocalPath bool) (*agentdv1.CheckMergeWorkspacesResponse, error) {
	return p.checkMerge(ctx, workdirs, targetBaseRef, applyToLocalPath, "")
}

func (p *Provider) ApplyMerge(ctx context.Context, workdirs []string, expectedMergedTreeSHA, targetBaseRef string) (*agentdv1.ApplyWorkspaceMergeResponse, error) {
	if strings.TrimSpace(expectedMergedTreeSHA) == "" {
		return nil, errors.New("expected_merged_tree_sha is required")
	}
	result, err := p.checkMerge(ctx, workdirs, targetBaseRef, true, expectedMergedTreeSHA)
	if err != nil {
		return nil, err
	}
	return &agentdv1.ApplyWorkspaceMergeResponse{Applied: result.Applied, MergedTreeSha: result.MergedTreeSha,
		ChangedFiles: result.ChangedFiles, ConflictFiles: result.ConflictFiles, Conflicts: result.Conflicts, Message: result.Message}, nil
}

func (p *Provider) checkMerge(ctx context.Context, workdirs []string, targetBaseRef string, applyToLocalPath bool, expected string) (*agentdv1.CheckMergeWorkspacesResponse, error) {
	if len(workdirs) == 0 {
		return nil, errors.New("at least one worktree is required")
	}
	var repo string
	var heads []string
	var recordedBase string
	sharedBase := true
	for _, dir := range workdirs {
		if strings.TrimSpace(dir) == "" {
			return nil, errors.New("empty worktree path")
		}
		common, err := commonDir(ctx, dir)
		if err != nil {
			return nil, err
		}
		if repo != "" && common != repo {
			return nil, errors.New("worktrees belong to different Git repositories")
		}
		repo = common
	}
	lock := p.lockForRepo(repo)
	lock.Lock()
	defer lock.Unlock()
	if err := p.recoverApplyJournal(ctx, repo); err != nil {
		return nil, err
	}
	for _, dir := range workdirs {
		summary, err := p.Inspect(ctx, dir)
		if err != nil {
			return nil, err
		}
		if recordedBase == "" {
			recordedBase = summary.BaseSha
		}
		sharedBase = sharedBase && recordedBase == summary.BaseSha
		heads = append(heads, summary.HeadSha)
	}
	base := recordedBase
	if targetBaseRef != "" {
		var err error
		base, err = resolveCommit(ctx, repo, targetBaseRef)
		if err != nil {
			return nil, err
		}
	} else if !sharedBase {
		base = heads[0]
		for _, head := range heads[1:] {
			var err error
			base, err = gitText(ctx, repo, "merge-base", base, head)
			if err != nil {
				return nil, err
			}
		}
	}
	staging, err := p.stagingDir()
	if err != nil {
		return nil, err
	}
	accumulated := base
	var merged string
	for i, dir := range workdirs {
		tree, err := snapshotWorktree(ctx, dir, heads[i], staging)
		if err != nil {
			return nil, err
		}
		head, err := resolveCommit(ctx, dir, "HEAD")
		if err != nil {
			return nil, err
		}
		if head != heads[i] {
			return nil, fmt.Errorf("worktree HEAD changed during snapshot: %q", dir)
		}
		candidate, err := commitTree(ctx, repo, tree, base, "agentd workspace snapshot")
		if err != nil {
			return nil, err
		}
		if i == 0 {
			merged, accumulated = tree, candidate
			continue
		}
		out, err := gitOutput(ctx, repo, "merge-tree", "--write-tree", "--name-only", "-z", "--merge-base="+base, accumulated, candidate)
		fields := nulFields(out)
		if err != nil {
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != 1 || len(fields) < 2 || fields[1] == "" {
				return nil, err
			}
			var paths []string
			for _, path := range fields[1:] {
				if path == "" {
					break
				}
				paths = append(paths, path)
			}
			return mergeConflicts(paths, "Git three-way merge conflict"), nil
		}
		merged = fields[0]
		accumulated, err = commitTree(ctx, repo, merged, base, "agentd merged workspace snapshot")
		if err != nil {
			return nil, err
		}
	}
	paths, err := changedPaths(ctx, repo, base, merged)
	if err != nil {
		return nil, err
	}
	result := &agentdv1.CheckMergeWorkspacesResponse{Clean: true, MergedTreeSha: merged}
	for _, path := range paths {
		result.ChangedFiles = append(result.ChangedFiles, strings.ToValidUTF8(path, "�"))
	}
	if expected != "" && merged != expected {
		return nil, fmt.Errorf("merged tree changed since pre-check: expected %s, got %s", expected, merged)
	}
	if !applyToLocalPath {
		return result, nil
	}
	// External worktrees of a shadow repository have no per-worktree
	// metadata. applyShadow validates the repository binding independently.
	_, shadowErr := os.Stat(filepath.Join(repo, shadowMetadata))
	if shadowErr != nil && !errors.Is(shadowErr, os.ErrNotExist) {
		return nil, shadowErr
	}
	var linked *worktreeMeta
	for _, dir := range workdirs {
		meta, managed, err := p.managedMetadata(ctx, dir, repo)
		if err != nil {
			return nil, err
		}
		if expected != "" && shadowErr != nil {
			var binding worktreeMeta
			if err := readJSON(p.linkedBinding(dir), &binding); err != nil || binding.Source != meta.Source || binding.SourceBranch != meta.SourceBranch || binding.BaseSHA != meta.BaseSHA || binding.SessionID != meta.SessionID {
				return nil, errors.New("local worktree origin cannot be verified")
			}
			if !managed || !meta.ManagedWT || meta.RestoredSnapshot || meta.Source == "" || meta.BaseSHA != base ||
				(linked != nil && (linked.Source != meta.Source || linked.SourceBranch != meta.SourceBranch)) {
				return nil, errors.New("merge requires local managed worktrees from one source and base")
			}
			linked = &meta
		}
		if meta.RestoredSnapshot && meta.ShadowGit {
			return nil, errors.New("restored shadow snapshot has no original local directory for writeback")
		}
	}
	if linked != nil {
		return p.applyLinked(ctx, repo, *linked, result)
	}
	return p.applyShadow(ctx, repo, base, accumulated, result)
}

func changedPaths(ctx context.Context, repo, base, tree string) ([]string, error) {
	out, err := gitOutput(ctx, repo, "diff", "--no-renames", "--name-only", "-z", base, tree, "--")
	if len(out) == 0 || err != nil {
		return nil, err
	}
	return nulFields(out), nil
}

func mergeConflicts(paths []string, reason string) *agentdv1.CheckMergeWorkspacesResponse {
	result := &agentdv1.CheckMergeWorkspacesResponse{Message: reason}
	for _, path := range paths {
		path = strings.ToValidUTF8(path, "�")
		result.ConflictFiles = append(result.ConflictFiles, path)
		result.Conflicts = append(result.Conflicts, &agentdv1.MergeConflictDetail{Path: path, Reason: reason})
	}
	return result
}

func staleShadowBase(base, current string) error {
	return fmt.Errorf("shadow merge base %s is stale; current shadow base is %s", base, current)
}
