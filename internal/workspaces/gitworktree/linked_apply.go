package gitworktree

import (
	"context"
	"crypto/rand"
	"errors"
	"os"
	"path/filepath"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

// Bind the original checkout outside repository-controlled Git metadata.
func (p *Provider) linkedBinding(dir string) string {
	return filepath.Join(p.repoCacheDir, "linked-"+shortHash(dir)+".json")
}

// The provider's repository lock is held throughout. Reuse the bounded,
// permission-preserving file transaction without updating Git's index or refs.
func (p *Provider) applyLinked(ctx context.Context, repo string, meta worktreeMeta, result *pb.CheckMergeWorkspacesResponse) (*pb.CheckMergeWorkspacesResponse, error) {
	source, err := canonicalDir(meta.Source)
	if err != nil || source != meta.Source {
		return nil, errors.New("local Git source moved")
	}
	if err := p.checkSource(ctx, source); err != nil {
		return nil, err
	}
	top, err := revParse(ctx, source, "--show-toplevel")
	if err != nil || top != source {
		return nil, errors.New("writeback requires the original Git project root")
	}
	common, err := commonDir(ctx, source)
	if err != nil || common != repo {
		return nil, errors.New("local Git source repository changed")
	}
	storage := filepath.Join(p.repoCacheDir, "linked-"+shortHash(source))
	if err := os.MkdirAll(storage, 0700); err != nil {
		return nil, err
	}
	storage, err = canonicalDir(storage)
	if err != nil || inside(source, storage) {
		return nil, errors.New("linked journal must be outside the project")
	}
	root, err := os.OpenRoot(source)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	var pending applyJournal
	if err := readJSON(filepath.Join(storage, journalName), &pending); err == nil {
		if pending.Source != source || pending.State == "committed" {
			return nil, errors.New("invalid linked journal source")
		}
		pending.storage = storage
		if err := pending.recover(ctx, storage, root); err != nil {
			return nil, err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}

	verifyBase := func() error {
		branch, head, err := checkout(ctx, source)
		if err != nil || head != meta.BaseSHA || branch != meta.SourceBranch {
			return errors.New("project branch or HEAD changed since workspace creation")
		}
		if err := runGit(ctx, source, "diff", "--quiet", "--cached", "--no-ext-diff", meta.BaseSHA, "--"); err != nil {
			return errors.New("project index must be clean before applying changes")
		}
		return nil
	}
	if err := verifyBase(); err != nil {
		return nil, err
	}
	dirty, err := gitOutput(ctx, source, "status", "--porcelain", "--untracked-files=normal")
	if err != nil {
		return nil, err
	}
	if len(dirty) > 0 {
		return nil, errors.New("project working tree must be clean before applying changes")
	}
	paths, err := changedPaths(ctx, repo, meta.BaseSHA, result.MergedTreeSha)
	if err != nil {
		return nil, err
	}
	j := applyJournal{storage: storage, State: "preparing", Source: source, Base: meta.BaseSHA, BaseTree: meta.BaseSHA, Tree: result.MergedTreeSha, Dir: ".agentd-apply-" + rand.Text()}
	if err := j.save(storage); err != nil {
		return nil, err
	}
	rollback := func(err error) (*pb.CheckMergeWorkspacesResponse, error) {
		return nil, errors.Join(err, j.recover(context.WithoutCancel(ctx), storage, root))
	}
	changes, err := stageChanges(ctx, repo, root, paths, &j)
	if err != nil {
		return rollback(err)
	}
	if err := verifyBase(); err != nil {
		return rollback(err)
	}
	if err := syncSourceDirs(root, j.Dir, "."); err != nil {
		return rollback(err)
	}
	j.State = "applying"
	if err := j.save(storage); err != nil {
		return rollback(err)
	}
	if err := changes.install(ctx, repo, root, &j); err != nil {
		return rollback(err)
	}
	if err := verifyBase(); err != nil {
		return rollback(err)
	}
	// Verify the result via a temporary index, excluding the recovery files.
	staging, err := p.stagingDir()
	if err != nil {
		return rollback(err)
	}
	actual, err := indexTree(ctx, source, staging, func(env []string) error {
		if err := executeGit(ctx, source, env, nil, nil, "read-tree", meta.BaseSHA); err != nil {
			return err
		}
		return executeGit(ctx, source, env, nil, nil, "add", "-A", "--", ".", ":(exclude)"+j.Dir)
	})
	if err != nil {
		return rollback(err)
	}
	if actual != j.Tree {
		return rollback(errors.New("project contents changed during merge"))
	}
	j.State = "linked-installed"
	if err := j.save(storage); err != nil {
		j.State = "applying"
		return rollback(err)
	}
	if err := j.recover(context.WithoutCancel(ctx), storage, root); err != nil {
		return nil, err
	}
	result.Applied = true
	return result, nil
}
