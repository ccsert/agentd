package gitworktree

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path"
	"path/filepath"
	"strings"

	"golang.org/x/sync/errgroup"
)

const (
	shadowMetadata   = "agentd-shadow.json"
	shadowFileLimit  = 16 << 20
	shadowTotalLimit = 256 << 20
)

type shadowMeta struct {
	Source   string `json:"source_local_path"`
	ID       string `json:"shadow_base_id"`
	BaseSHA  string `json:"base_sha"`
	BaseTree string `json:"base_tree_sha"`
}

func verifyNonGit(source string) error {
	for dir := source; ; dir = filepath.Dir(dir) {
		if _, err := os.Lstat(filepath.Join(dir, ".git")); !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("Git metadata exists or could not be checked at %q", dir)
		}
		if dir == filepath.Dir(dir) {
			return nil
		}
	}
}

func inside(parent, path string) bool {
	rel, err := filepath.Rel(parent, path)
	return err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

func (p *Provider) shadowSource(repo string, meta shadowMeta) (string, error) {
	cache, err := canonicalDir(p.repoCacheDir)
	if err != nil {
		return "", err
	}
	source, err := canonicalDir(meta.Source)
	if err != nil {
		return "", err
	}
	expected := filepath.Join(cache, "shadow-"+shortHash(source+"|"+meta.ID)+".git")
	if source != meta.Source || repo != expected || inside(source, repo) {
		return "", errors.New("shadow repository source mismatch")
	}
	return source, verifyNonGit(source)
}

func (p *Provider) prepareShadow(ctx context.Context, repo, source, id string) (shadowMeta, error) {
	var meta shadowMeta
	if inside(source, repo) {
		return meta, errors.New("shadow cache must be outside local_path")
	}
	err := readJSON(filepath.Join(repo, shadowMetadata), &meta)
	if err == nil {
		if meta.Source != source || meta.ID != id {
			return meta, errors.New("shadow repository source mismatch")
		}
		return meta, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return meta, err
	}
	staging, err := os.MkdirTemp(filepath.Dir(repo), ".shadow-")
	if err != nil {
		return meta, err
	}
	defer os.RemoveAll(staging)
	if err := runGit(ctx, staging, "init", "--bare", "--object-format=sha1", "--initial-branch=agentd-base"); err != nil {
		return meta, err
	}
	if err := writeShadowExcludes(ctx, staging); err != nil {
		return meta, err
	}
	root, err := os.OpenRoot(source)
	if err != nil {
		return meta, err
	}
	defer root.Close()
	tree, err := p.snapshotSource(ctx, staging, root, "")
	if err != nil {
		return meta, err
	}
	commit, err := commitTree(ctx, staging, tree, "", "agentd shadow base")
	if err != nil {
		return meta, err
	}
	if err := runGit(ctx, staging, "update-ref", "refs/heads/agentd-base", commit); err != nil {
		return meta, err
	}
	meta = shadowMeta{Source: source, ID: id, BaseSHA: commit, BaseTree: tree}
	if err := writeJSON(filepath.Join(staging, shadowMetadata), meta); err != nil {
		return meta, err
	}
	return meta, os.Rename(staging, repo)
}

func shadowTrackedPaths(ctx context.Context, repo, tree string) (map[string]bool, error) {
	out, err := gitOutput(ctx, repo, "ls-tree", "-r", "--name-only", "-z", tree)
	if err != nil {
		return nil, err
	}
	// False identifies a file; true identifies an ancestor directory.
	tracked := make(map[string]bool)
	for name := range strings.SplitSeq(strings.TrimSuffix(string(out), "\x00"), "\x00") {
		if name == "" {
			continue
		}
		tracked[name] = false
		for dir := path.Dir(name); dir != "." && !tracked[dir]; dir = path.Dir(dir) {
			tracked[dir] = true
		}
	}
	return tracked, nil
}

func (p *Provider) snapshotSource(ctx context.Context, repo string, root *os.Root, staging string) (string, error) {
	return p.snapshotTrackedSource(ctx, repo, root, staging, nil)
}

// Files already in the tree being verified stay visible to the writeback
// checks even when they would be ignored as new, untracked files.
func (p *Provider) snapshotTrackedSource(ctx context.Context, repo string, root *os.Root, staging string, tracked map[string]bool) (string, error) {
	objects, err := openShadowObjects(ctx, repo)
	if err != nil {
		return "", err
	}
	defer objects.root.Close()
	writes, writeCtx := errgroup.WithContext(ctx)
	writes.SetLimit(8)
	var entries bytes.Buffer
	var total int
	var ignores shadowIgnores
	var skippedFiles, skippedDirs int
	err = fs.WalkDir(root.FS(), ".", func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := writeCtx.Err(); err != nil {
			return err
		}
		if path == staging || strings.EqualFold(entry.Name(), ".git") {
			if entry.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		ignored := path != "." && ignores.matches(path, entry)
		if ignored {
			isDir, exists := tracked[path]
			if !exists || isDir != entry.IsDir() {
				if entry.IsDir() {
					skippedDirs++
					return fs.SkipDir
				}
				skippedFiles++
				return nil
			}
		}
		if entry.IsDir() {
			if ignored {
				ignores.enterIgnored(path)
				return nil
			}
			return ignores.load(writeCtx, root, path)
		}
		if !entry.Type().IsRegular() {
			return nil
		}
		data, info, err := readShadowFile(writeCtx, root, path)
		if err != nil {
			return err
		}
		total += len(data)
		if total > shadowTotalLimit {
			return fmt.Errorf("shadow snapshot exceeds size limit at %q", path)
		}
		hash, err := objects.writeBlob(writeCtx, writes, data)
		if err != nil {
			return fmt.Errorf("write shadow blob for %q: %w", path, err)
		}
		mode := "100644"
		if info.Mode()&0100 != 0 {
			mode = "100755"
		}
		fmt.Fprintf(&entries, "%s %s\t%s%c", mode, hash, path, 0)
		return nil
	})
	if err := errors.Join(err, writes.Wait()); err != nil {
		return "", err
	}
	indexStaging, err := p.stagingDir()
	if err != nil {
		return "", err
	}
	tree, err := indexTree(ctx, repo, indexStaging, func(env []string) error {
		return executeGit(ctx, repo, env, &entries, nil, "update-index", "-z", "--index-info")
	})
	if err == nil && skippedFiles+skippedDirs != 0 {
		slog.InfoContext(ctx, "shadow snapshot skipped ignored entries",
			"skipped_files", skippedFiles, "skipped_directories", skippedDirs)
	}
	return tree, err
}

func commitTree(ctx context.Context, repo, tree, parent, message string) (string, error) {
	env := []string{"GIT_AUTHOR_NAME=agentd", "GIT_AUTHOR_EMAIL=agentd@local", "GIT_COMMITTER_NAME=agentd", "GIT_COMMITTER_EMAIL=agentd@local",
		"GIT_AUTHOR_DATE=2000-01-01T00:00:00Z", "GIT_COMMITTER_DATE=2000-01-01T00:00:00Z"}
	args := []string{"-c", "commit.gpgSign=false", "commit-tree", tree, "-m", message}
	if parent != "" {
		args = append(args, "-p", parent)
	}
	var out bytes.Buffer
	err := executeGit(ctx, repo, env, nil, &out, args...)
	return strings.TrimSpace(out.String()), err
}
