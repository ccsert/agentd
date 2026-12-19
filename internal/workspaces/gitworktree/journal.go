package gitworktree

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

const journalName = "agentd-apply-journal.json"

type applyJournal struct {
	storage                                          string // Local Git transactions live in the private cache, never in the project.
	State, Source, Base, BaseTree, Commit, Tree, Dir string
	Files                                            []fileChange
	Restoring                                        bool
	CreatedDirs                                      []string
	RemovedDirs                                      []removedDir
}

func (j *applyJournal) save(repo string) error {
	if j.storage != "" {
		repo = j.storage
	}
	return writeJSON(filepath.Join(repo, journalName), j)
}

// The caller holds the repository lock.
func (p *Provider) recoverApplyJournal(ctx context.Context, repo string) error {
	var j applyJournal
	if err := readJSON(filepath.Join(repo, journalName), &j); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	var meta shadowMeta
	if err := readJSON(filepath.Join(repo, shadowMetadata), &meta); err != nil {
		return err
	}
	source, err := p.shadowSource(repo, meta)
	if err != nil {
		return err
	}
	if source != j.Source {
		return errors.New("invalid shadow journal source")
	}
	lock := p.lockForRepo("source:" + source)
	lock.Lock()
	defer lock.Unlock()
	root, err := os.OpenRoot(source)
	if err != nil {
		return err
	}
	defer root.Close()
	return j.recover(ctx, repo, root)
}

func (j *applyJournal) recover(ctx context.Context, repo string, root *os.Root) error {
	if filepath.Base(j.Dir) != j.Dir || !strings.HasPrefix(j.Dir, ".agentd-apply-") {
		return errors.New("invalid shadow staging directory")
	}
	switch j.State {
	case "applying":
		if err := j.rollback(repo, root); err != nil {
			return fmt.Errorf("restore shadow source: %w", err)
		}
		j.State = "preparing"
		if err := j.save(repo); err != nil {
			return err
		}
	case "committed":
		var meta shadowMeta
		path := filepath.Join(repo, shadowMetadata)
		if err := readJSON(path, &meta); err != nil {
			return err
		}
		head, err := resolveCommit(ctx, repo, "refs/heads/agentd-base")
		if err != nil {
			return err
		}
		if head != j.Commit {
			if err := runGit(ctx, repo, "update-ref", "refs/heads/agentd-base", j.Commit, j.Base); err != nil {
				return err
			}
		}
		meta.BaseSHA, meta.BaseTree = j.Commit, j.Tree
		if err := writeJSON(path, meta); err != nil {
			return err
		}
	case "linked-installed":
		if j.storage == "" {
			return errors.New("invalid linked journal")
		}
	case "preparing":
	default:
		return fmt.Errorf("invalid shadow journal state %q", j.State)
	}
	if err := root.RemoveAll(j.Dir); err != nil {
		return err
	}
	if err := syncSourceDirs(root, "."); err != nil {
		return err
	}
	if err := os.Remove(filepath.Join(repo, journalName)); err != nil {
		return err
	}
	return syncDir(repo)
}

func (j *applyJournal) rollback(repo string, root *os.Root) error {
	if !j.Restoring {
		if err := j.undoInstall(root); err != nil {
			return err
		}
		j.Restoring = true
		if err := j.save(repo); err != nil {
			return err
		}
	}
	for _, change := range j.Files {
		if _, err := root.Lstat(change.Backup); errors.Is(err, os.ErrNotExist) {
			continue
		} else if err != nil {
			return err
		}
		if err := checkParents(root, filepath.Dir(change.Path)); err != nil {
			return err
		}
		if _, err := root.Lstat(change.Path); !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("cannot restore backup over %q", change.Path)
		}
		if err := root.Rename(change.Backup, change.Path); err != nil {
			return err
		}
		if err := syncSourceDirs(root, j.Dir, filepath.Dir(change.Path)); err != nil {
			return err
		}
	}
	return nil
}

func (j *applyJournal) undoInstall(root *os.Root) error {
	// A retained staging link identifies files installed by this transaction.
	for _, change := range slices.Backward(j.Files) {
		if change.Replacement == "" {
			continue
		}
		staged, err := root.Lstat(change.Replacement)
		if err != nil {
			return err
		}
		current, err := root.Lstat(change.Path)
		if err == nil && os.SameFile(staged, current) {
			if err := checkParents(root, filepath.Dir(change.Path)); err != nil {
				return err
			}
			if err := root.Remove(change.Path); err != nil {
				return err
			}
			if err := syncSourceDirs(root, filepath.Dir(change.Path)); err != nil {
				return err
			}
		}
	}
	for _, dir := range slices.Backward(j.CreatedDirs) {
		info, err := root.Lstat(dir)
		if errors.Is(err, os.ErrNotExist) || err == nil && !info.IsDir() {
			continue
		}
		if err != nil {
			return err
		}
		if err := checkParents(root, filepath.Dir(dir)); err != nil {
			return err
		}
		if err := root.Remove(dir); err != nil {
			return err
		}
		if err := syncSourceDirs(root, filepath.Dir(dir)); err != nil {
			return err
		}
	}
	for _, dir := range slices.Backward(j.RemovedDirs) {
		if err := checkParents(root, filepath.Dir(dir.Path)); err != nil {
			return err
		}
		if err := root.Mkdir(dir.Path, dir.Mode); err != nil && !errors.Is(err, os.ErrExist) {
			return err
		}
		if err := syncSourceDirs(root, filepath.Dir(dir.Path)); err != nil {
			return err
		}
	}
	return nil
}

func syncSourceDirs(root *os.Root, paths ...string) error {
	for _, path := range paths {
		if err := syncRootDir(root, path); err != nil {
			return err
		}
	}
	return nil
}
