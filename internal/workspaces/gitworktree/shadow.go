package gitworktree

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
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
	if err := runGit(ctx, staging, "init", "--bare", "--initial-branch=agentd-base"); err != nil {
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

func (p *Provider) snapshotSource(ctx context.Context, repo string, root *os.Root, staging string) (string, error) {
	var entries bytes.Buffer
	var total int
	err := fs.WalkDir(root.FS(), ".", func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if path == staging || strings.EqualFold(entry.Name(), ".git") {
			if entry.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		if !entry.Type().IsRegular() {
			return nil
		}
		f, err := root.Open(filepath.FromSlash(path))
		if err != nil {
			return err
		}
		defer f.Close()
		info, err := f.Stat()
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() || info.Size() > shadowFileLimit {
			return fmt.Errorf("invalid or oversized shadow snapshot file %q", path)
		}
		data, err := io.ReadAll(io.LimitReader(f, shadowFileLimit+1))
		if err != nil {
			return err
		}
		total += len(data)
		if len(data) > shadowFileLimit || total > shadowTotalLimit {
			return fmt.Errorf("shadow snapshot exceeds size limit at %q", path)
		}
		var hash bytes.Buffer
		if err := executeGit(ctx, repo, nil, bytes.NewReader(data), &hash, "hash-object", "-w", "--stdin"); err != nil {
			return err
		}
		mode := "100644"
		if info.Mode()&0100 != 0 {
			mode = "100755"
		}
		fmt.Fprintf(&entries, "%s %s\t%s%c", mode, strings.TrimSpace(hash.String()), path, 0)
		return nil
	})
	if err != nil {
		return "", err
	}
	indexStaging, err := p.stagingDir()
	if err != nil {
		return "", err
	}
	return indexTree(ctx, repo, indexStaging, func(env []string) error {
		return executeGit(ctx, repo, env, &entries, nil, "update-index", "-z", "--index-info")
	})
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
