package gitworktree

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

func (p *Provider) applyShadow(ctx context.Context, repo, base, commit string, result *agentdv1.CheckMergeWorkspacesResponse) (*agentdv1.CheckMergeWorkspacesResponse, error) {
	metadata := filepath.Join(repo, shadowMetadata)
	var meta shadowMeta
	if err := readJSON(metadata, &meta); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, errors.New("apply_to_local_path requires a shadow Git workspace; use a standard Git branch merge or pull request")
		}
		return nil, err
	}
	canonical, err := canonicalDir(meta.Source)
	if err != nil {
		return nil, err
	}
	if canonical != meta.Source || inside(canonical, repo) {
		return nil, errors.New("shadow source path changed")
	}
	if err := verifyNonGit(canonical); err != nil {
		return nil, err
	}
	lock := p.lockForRepo("source:" + canonical)
	lock.Lock()
	defer lock.Unlock()
	root, err := os.OpenRoot(canonical)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	current, err := snapshotSource(ctx, repo, root, "")
	if err != nil {
		return nil, err
	}
	if current != meta.BaseTree {
		diff, err := changedPaths(ctx, repo, meta.BaseTree, current)
		if err != nil {
			return nil, err
		}
		return mergeConflicts(diff, "original local directory changed externally since shadow base snapshot"), nil
	}
	if result.MergedTreeSha == meta.BaseTree {
		result.Applied = true
		return result, nil
	}
	if base != meta.BaseSHA {
		return nil, staleShadowBase(base, meta.BaseSHA)
	}
	paths, err := changedPaths(ctx, repo, meta.BaseTree, result.MergedTreeSha)
	if err != nil {
		return nil, err
	}
	changes, err := stageChanges(ctx, repo, result.MergedTreeSha, root, paths)
	if err != nil {
		return nil, err
	}
	preserveBackups := false
	defer func() {
		if !preserveBackups {
			root.RemoveAll(changes.dir)
		}
	}()
	rollback := func(err error) error {
		undoErr := changes.rollback(root)
		if undoErr != nil {
			preserveBackups = true
			return errors.Join(err, fmt.Errorf("restore shadow source (backups at %s): %w", filepath.Join(root.Name(), changes.dir), undoErr))
		}
		return err
	}
	// Repeat the comparison after preparing replacement files.
	current, err = snapshotSource(ctx, repo, root, changes.dir)
	if err != nil {
		return nil, err
	}
	if current != meta.BaseTree {
		diff, err := changedPaths(ctx, repo, meta.BaseTree, current)
		if err != nil {
			return nil, err
		}
		return mergeConflicts(diff, "original local directory changed externally since shadow base snapshot"), nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := changes.install(root); err != nil {
		return nil, rollback(err)
	}
	installed, err := snapshotSource(ctx, repo, root, changes.dir)
	if err != nil {
		return nil, rollback(err)
	}
	if installed != result.MergedTreeSha {
		return nil, rollback(errors.New("shadow source changed during apply"))
	}
	oldBase := meta.BaseSHA
	if err := runGit(ctx, repo, "update-ref", "refs/heads/agentd-base", commit, oldBase); err != nil {
		return nil, rollback(err)
	}
	meta.BaseSHA, meta.BaseTree = commit, result.MergedTreeSha
	if err := writeJSON(metadata, meta); err != nil {
		return nil, rollback(errors.Join(err, runGit(context.WithoutCancel(ctx), repo, "update-ref", "refs/heads/agentd-base", oldBase, commit)))
	}
	result.Applied = true
	return result, nil
}

type fileChange struct {
	path, replacement, backup string
	backedUp, installed       bool
}

type stagedChanges struct {
	dir         string
	files       []fileChange
	createdDirs []string
	removedDirs []removedDir
}

func safePath(path string) (string, error) {
	local, err := filepath.Localize(path)
	if err != nil || local == "." {
		return "", fmt.Errorf("unsafe shadow path %q", path)
	}
	for _, part := range strings.Split(path, "/") {
		if strings.EqualFold(part, ".git") {
			return "", fmt.Errorf("unsafe shadow path %q", path)
		}
	}
	return local, nil
}

type removedDir struct {
	path string
	mode fs.FileMode
}

// Check ancestors before inspecting the destination itself so symlink parents
// are rejected even when a link would resolve within the source directory.
func checkParents(root *os.Root, dir string) error {
	if dir == "." {
		return nil
	}
	if err := checkParents(root, filepath.Dir(dir)); err != nil {
		return err
	}
	info, err := root.Lstat(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("unsafe shadow destination parent %q", dir)
	}
	return nil
}

func stageChanges(ctx context.Context, repo, tree string, root *os.Root, paths []string) (*stagedChanges, error) {
	// Use the source filesystem for atomic per-file renames.
	temp, err := os.MkdirTemp(root.Name(), ".agentd-apply-")
	if err != nil {
		return nil, err
	}
	temp = filepath.Base(temp)
	changes := &stagedChanges{dir: temp}
	keep := false
	defer func() {
		if !keep {
			root.RemoveAll(temp)
		}
	}()
	var total int
	for i, path := range paths {
		local, err := safePath(path)
		if err != nil {
			return nil, err
		}
		entry, err := gitOutput(ctx, repo, "--literal-pathspecs", "ls-tree", "-z", tree, "--", path)
		if err != nil {
			return nil, err
		}
		change := fileChange{path: local, backup: filepath.Join(temp, fmt.Sprintf("old-%d", i))}
		if len(entry) != 0 && !strings.HasPrefix(string(entry), "040000 tree ") {
			header, _, _ := strings.Cut(string(entry), "\t")
			fields := strings.Fields(header)
			if len(fields) != 3 || fields[1] != "blob" || (fields[0] != "100644" && fields[0] != "100755") {
				return nil, fmt.Errorf("cannot apply non-regular Git entry %q", path)
			}
			blob := limitedPatch{limit: shadowFileLimit}
			if err := executeGit(ctx, repo, nil, nil, &blob, "cat-file", "blob", fields[2]); err != nil {
				return nil, err
			}
			total += blob.buffer.Len()
			if blob.truncated || total > shadowTotalLimit {
				return nil, fmt.Errorf("shadow apply exceeds size limit at %q", path)
			}
			mode := fs.FileMode(0644)
			if fields[0] == "100755" {
				mode = 0755
			}
			change.replacement = filepath.Join(temp, fmt.Sprintf("new-%d", i))
			if err := root.WriteFile(change.replacement, blob.buffer.Bytes(), mode); err != nil {
				return nil, err
			}
			if err := root.Chmod(change.replacement, mode); err != nil {
				return nil, err
			}
		}
		changes.files = append(changes.files, change)
	}
	keep = true
	return changes, nil
}

func (s *stagedChanges) install(root *os.Root) error {
	// Move original files aside first. This also clears file-to-directory
	// transitions before installing their descendants.
	for i := range s.files {
		change := &s.files[i]
		if err := checkParents(root, filepath.Dir(change.path)); err != nil {
			return err
		}
		info, err := root.Lstat(change.path)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		if info.IsDir() && change.replacement != "" {
			continue
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("unsafe shadow destination %q", change.path)
		}
		if err := root.Rename(change.path, change.backup); err != nil {
			return err
		}
		change.backedUp = true
	}
	for i := range s.files {
		change := &s.files[i]
		if change.replacement == "" {
			continue
		}
		if err := checkParents(root, filepath.Dir(change.path)); err != nil {
			return err
		}
		info, err := root.Lstat(change.path)
		if err == nil && info.IsDir() {
			if err := s.removeEmptyTree(root, change.path); err != nil {
				return err
			}
		} else if !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("shadow destination changed during apply: %q", change.path)
		}
		if err := s.createParents(root, filepath.Dir(change.path)); err != nil {
			return err
		}
		if err := root.Rename(change.replacement, change.path); err != nil {
			return err
		}
		change.installed = true
	}
	return nil
}

func (s *stagedChanges) removeEmptyTree(root *os.Root, path string) error {
	var dirs []removedDir
	err := fs.WalkDir(root.FS(), filepath.ToSlash(path), func(name string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !entry.IsDir() {
			return fmt.Errorf("shadow destination contains an untracked entry %q", name)
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		dirs = append(dirs, removedDir{path: filepath.FromSlash(name), mode: info.Mode().Perm()})
		return nil
	})
	if err != nil {
		return err
	}
	for i := len(dirs) - 1; i >= 0; i-- {
		if err := root.Remove(dirs[i].path); err != nil {
			return err
		}
		s.removedDirs = append(s.removedDirs, dirs[i])
	}
	return nil
}

func (s *stagedChanges) createParents(root *os.Root, dir string) error {
	if dir == "." {
		return nil
	}
	if err := s.createParents(root, filepath.Dir(dir)); err != nil {
		return err
	}
	if err := root.Mkdir(dir, 0755); err != nil {
		if errors.Is(err, fs.ErrExist) {
			return nil
		}
		return err
	}
	s.createdDirs = append(s.createdDirs, dir)
	return nil
}

func (s *stagedChanges) rollback(root *os.Root) error {
	var rollbackErr error
	for i := len(s.files) - 1; i >= 0; i-- {
		change := s.files[i]
		if change.installed {
			rollbackErr = errors.Join(rollbackErr, root.Remove(change.path))
		}
	}
	for i := len(s.createdDirs) - 1; i >= 0; i-- {
		rollbackErr = errors.Join(rollbackErr, root.Remove(s.createdDirs[i]))
	}
	for i := len(s.removedDirs) - 1; i >= 0; i-- {
		dir := s.removedDirs[i]
		rollbackErr = errors.Join(rollbackErr, root.Mkdir(dir.path, dir.mode))
	}
	for _, change := range s.files {
		if change.backedUp {
			rollbackErr = errors.Join(rollbackErr, root.Rename(change.backup, change.path))
		}
	}

	return rollbackErr
}
