package gitworktree

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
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
	canonical, err := p.shadowSource(repo, meta)
	if err != nil {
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
	tracked, err := shadowTrackedPaths(ctx, repo, meta.BaseTree)
	if err != nil {
		return nil, err
	}
	current, err := p.snapshotTrackedSource(ctx, repo, root, "", tracked)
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
	j := applyJournal{State: "preparing", Source: canonical, Base: meta.BaseSHA, BaseTree: meta.BaseTree,
		Commit: commit, Tree: result.MergedTreeSha, Dir: ".agentd-apply-" + rand.Text()}
	if err := j.save(repo); err != nil {
		return nil, err
	}
	defer func() {
		if j.State == "preparing" {
			_ = j.recover(ctx, repo, root)
		}
	}()
	changes, err := stageChanges(ctx, repo, root, paths, &j)
	if err != nil {
		return nil, err
	}
	rollback := func(err error) error {
		return errors.Join(err, j.recover(context.WithoutCancel(ctx), repo, root))
	}
	// Repeat the comparison after preparing replacement files.
	current, err = p.snapshotTrackedSource(ctx, repo, root, changes.dir, tracked)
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
	mergedPaths, err := shadowTrackedPaths(ctx, repo, result.MergedTreeSha)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := syncSourceDirs(root, j.Dir, "."); err != nil {
		return nil, err
	}
	j.State = "applying"
	if err := j.save(repo); err != nil {
		return nil, err
	}
	if err := changes.install(ctx, repo, root, &j); err != nil {
		return nil, rollback(err)
	}
	installed, err := p.snapshotTrackedSource(ctx, repo, root, changes.dir, mergedPaths)
	if err != nil {
		return nil, rollback(err)
	}
	if installed != result.MergedTreeSha {
		return nil, rollback(errors.New("shadow source changed during apply"))
	}
	j.State = "committed"
	if err := j.save(repo); err != nil {
		return nil, err
	}
	if err := j.recover(context.WithoutCancel(ctx), repo, root); err != nil {
		return nil, err
	}
	result.Applied = true
	return result, nil
}

type fileChange struct {
	Path, Replacement, Backup string
	Blob, OldMode, NewMode    string
}

type stagedChanges struct {
	dir   string
	files []fileChange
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
	Path string
	Mode fs.FileMode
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

func stageChanges(ctx context.Context, repo string, root *os.Root, paths []string, j *applyJournal) (*stagedChanges, error) {
	temp := j.Dir
	if err := root.Mkdir(temp, 0700); err != nil {
		return nil, err
	}
	changes := &stagedChanges{dir: temp}
	var total int
	for i, path := range paths {
		local, err := safePath(path)
		if err != nil {
			return nil, err
		}
		entry, err := gitOutput(ctx, repo, "--literal-pathspecs", "ls-tree", "-z", j.Tree, "--", path)
		if err != nil {
			return nil, err
		}
		change := fileChange{Path: local, Backup: filepath.Join(temp, fmt.Sprintf("old-%d", i))}
		base, err := gitOutput(ctx, repo, "--literal-pathspecs", "ls-tree", "-z", j.BaseTree, "--", path)
		if err != nil {
			return nil, err
		}
		header, _, _ := strings.Cut(string(base), "\t")
		if fields := strings.Fields(header); len(fields) == 3 && fields[1] == "blob" {
			change.Blob, change.OldMode = fields[2], fields[0]
		}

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
			change.Replacement = filepath.Join(temp, fmt.Sprintf("new-%d", i))
			change.NewMode = fields[0]
			if err := writeStaged(root, change.Replacement, blob.buffer.Bytes(), mode); err != nil {
				return nil, err
			}
			if err := root.Chmod(change.Replacement, mode); err != nil {
				return nil, err
			}
		}
		changes.files = append(changes.files, change)
	}
	j.Files = changes.files
	return changes, nil
}

func (s *stagedChanges) install(ctx context.Context, repo string, root *os.Root, j *applyJournal) error {
	// Move original files aside first. This also clears file-to-directory
	// transitions before installing their descendants.
	for i := range s.files {
		change := &s.files[i]
		if err := checkParents(root, filepath.Dir(change.Path)); err != nil {
			return err
		}
		info, err := root.Lstat(change.Path)
		if errors.Is(err, fs.ErrNotExist) && change.Blob == "" {
			continue
		}
		if err != nil {
			return err
		}
		if info.IsDir() && change.Blob == "" {
			continue
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("unsafe shadow destination %q", change.Path)
		}
		if change.Blob == "" {
			return fmt.Errorf("shadow destination contains an untracked entry %q", change.Path)
		}
		if err := root.Rename(change.Path, change.Backup); err != nil {
			return err
		}
		if err := syncSourceDirs(root, s.dir, filepath.Dir(change.Path)); err != nil {
			return err
		}
		mode, err := verifyBackup(ctx, repo, root, *change)
		if err != nil {
			return err
		}
		if change.Replacement != "" {
			if change.NewMode != change.OldMode {
				mode &^= 0100
				if change.NewMode == "100755" {
					mode |= 0100
				}
			}
			if err := root.Chmod(change.Replacement, mode); err != nil {
				return err
			}
		}
	}
	for i := range s.files {
		change := &s.files[i]
		if change.Replacement == "" {
			continue
		}
		if err := checkParents(root, filepath.Dir(change.Path)); err != nil {
			return err
		}
		info, err := root.Lstat(change.Path)
		if err == nil && info.IsDir() {
			if err := removeEmptyTree(repo, root, change.Path, j); err != nil {
				return err
			}
		} else if !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("shadow destination changed during apply: %q", change.Path)
		}
		if err := createParents(repo, root, filepath.Dir(change.Path), j); err != nil {
			return err
		}
		if err := root.Link(change.Replacement, change.Path); err != nil {
			return err
		}
		if err := syncSourceDirs(root, filepath.Dir(change.Path)); err != nil {
			return err
		}
	}
	return nil
}

func removeEmptyTree(repo string, root *os.Root, path string, j *applyJournal) error {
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
		dirs = append(dirs, removedDir{Path: filepath.FromSlash(name), Mode: info.Mode()})
		return nil
	})
	if err != nil {
		return err
	}
	for i := len(dirs) - 1; i >= 0; i-- {
		j.RemovedDirs = append(j.RemovedDirs, dirs[i])
		if err := j.save(repo); err != nil {
			return err
		}
		if err := root.Remove(dirs[i].Path); err != nil {
			return err
		}
		if err := syncSourceDirs(root, filepath.Dir(dirs[i].Path)); err != nil {
			return err
		}
	}
	return nil
}

func createParents(repo string, root *os.Root, dir string, j *applyJournal) error {
	if dir == "." {
		return nil
	}
	if err := createParents(repo, root, filepath.Dir(dir), j); err != nil {
		return err
	}
	if _, err := root.Lstat(dir); !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	j.CreatedDirs = append(j.CreatedDirs, dir)
	if err := j.save(repo); err != nil {
		return err
	}
	if err := root.Mkdir(dir, 0755); err != nil {
		return err
	}
	return syncSourceDirs(root, filepath.Dir(dir))
}

func writeStaged(root *os.Root, path string, data []byte, mode fs.FileMode) error {
	f, err := root.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, mode)
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	return errors.Join(err, f.Sync(), f.Close())
}

func verifyBackup(ctx context.Context, repo string, root *os.Root, change fileChange) (fs.FileMode, error) {
	info, err := root.Lstat(change.Backup)
	if err != nil {
		return 0, err
	}
	if !info.Mode().IsRegular() || info.Size() > shadowFileLimit {
		return 0, fmt.Errorf("invalid backup for %q", change.Path)
	}
	f, err := root.Open(change.Backup)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	var hash bytes.Buffer
	if err := executeGit(ctx, repo, nil, io.LimitReader(f, shadowFileLimit+1), &hash, "hash-object", "--stdin"); err != nil {
		return 0, err
	}
	mode := "100644"
	if info.Mode()&0100 != 0 {
		mode = "100755"
	}
	if strings.TrimSpace(hash.String()) != change.Blob || mode != change.OldMode {
		return 0, fmt.Errorf("shadow destination changed before backup: %q", change.Path)
	}
	return info.Mode(), nil
}
