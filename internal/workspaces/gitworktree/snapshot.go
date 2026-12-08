package gitworktree

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"agentd.dev/agentd/internal/spi"
)

var _ spi.WorkspaceSnapshottable = (*Provider)(nil)

const (
	snapshotRefs           = "refs/agentd-snap/"
	snapshotNamespaceBytes = 16
)

func (p *Provider) ExportSnapshot(ctx context.Context, workdir string, w io.Writer) (spi.SnapshotManifest, error) {
	dir, err := canonicalDir(workdir)
	if err != nil {
		return spi.SnapshotManifest{}, err
	}
	lock := p.lockForRepo("worktree:" + dir)
	lock.Lock()
	defer lock.Unlock()
	if err := requireWorktreeRoot(ctx, dir); err != nil {
		return spi.SnapshotManifest{}, err
	}
	common, err := commonDir(ctx, dir)
	if err != nil {
		return spi.SnapshotManifest{}, err
	}
	repoLock := p.lockForRepo(common)
	repoLock.Lock()
	defer repoLock.Unlock()

	head, err := resolveCommit(ctx, dir, "HEAD")
	if err != nil {
		return spi.SnapshotManifest{}, fmt.Errorf("snapshot requires a Git HEAD commit: %w", err)
	}
	shallow, err := revParse(ctx, dir, "--is-shallow-repository")
	if err != nil {
		return spi.SnapshotManifest{}, err
	}
	if shallow == "true" {
		return spi.SnapshotManifest{}, errors.New("snapshot requires complete Git history")
	}
	branch, err := workspaceBranch(ctx, dir)
	if err != nil {
		return spi.SnapshotManifest{}, err
	}
	admin, err := gitDir(ctx, dir)
	if err != nil {
		return spi.SnapshotManifest{}, err
	}
	var meta worktreeMeta
	if err := readJSON(filepath.Join(admin, worktreeMetadata), &meta); err != nil && !errors.Is(err, os.ErrNotExist) {
		return spi.SnapshotManifest{}, err
	}
	base := meta.BaseSHA
	if base == "" {
		base = head
	} else if resolved, err := resolveCommit(ctx, dir, base); err != nil || resolved != base {
		return spi.SnapshotManifest{}, fmt.Errorf("invalid workspace base commit %q", base)
	}

	temp, err := p.snapshotStaging()
	if err != nil {
		return spi.SnapshotManifest{}, err
	}
	defer os.RemoveAll(temp)
	headTree, err := revParse(ctx, dir, "--verify", head+"^{tree}")
	if err != nil {
		return spi.SnapshotManifest{}, err
	}
	tree, err := snapshotIndexTree(ctx, dir, temp, head)
	if err != nil {
		return spi.SnapshotManifest{}, err
	}
	m := snapshotArchiveManifest{
		Version: 1, WorkspaceDriver: p.Name(), BaseSHA: base, HeadSHA: head,
		Branch: branch, ShadowGit: meta.ShadowGit, HasUncommitted: tree != headTree,
		HeadRef: snapshotRefs + head[:2*snapshotNamespaceBytes] + "/head",
	}
	if m.HasUncommitted {
		m.WIPSHA, err = commitTree(ctx, dir, tree, head, "agentd workspace snapshot wip")
		if err != nil {
			return spi.SnapshotManifest{}, err
		}
	}
	if current, err := resolveCommit(ctx, dir, "HEAD"); err != nil || current != head {
		return spi.SnapshotManifest{}, errors.New("workspace HEAD changed during snapshot")
	}
	bundle := filepath.Join(temp, snapshotBundleName)
	if err := createSnapshotBundle(ctx, dir, bundle, m); err != nil {
		return spi.SnapshotManifest{}, err
	}
	if err := writeSnapshotArchive(ctx, w, m, bundle); err != nil {
		return spi.SnapshotManifest{}, err
	}
	return m.toSPI(), nil
}

func requireWorktreeRoot(ctx context.Context, dir string) error {
	root, err := revParse(ctx, dir, "--show-toplevel")
	if err == nil {
		root, err = canonicalDir(root)
	}
	if err != nil || root != dir {
		return fmt.Errorf("workspace %q is not a Git working tree root", dir)
	}
	return nil
}

func (p *Provider) snapshotStaging() (string, error) {
	root, err := p.stagingDir()
	if err != nil {
		return "", err
	}
	return os.MkdirTemp(root, "agentd-snapshot-")
}

func snapshotIndexTree(ctx context.Context, dir, temp, head string) (string, error) {
	source, err := revParse(ctx, dir, "--path-format=absolute", "--git-path", "index")
	if err != nil {
		return "", err
	}
	index := filepath.Join(temp, "index")
	env := []string{"GIT_INDEX_FILE=" + index}
	input, err := os.Open(source)
	switch {
	case err == nil:
		defer input.Close()
		if err := writeSnapshotFile(ctx, index, input); err != nil {
			return "", err
		}
	case errors.Is(err, os.ErrNotExist):
		if err := executeGit(ctx, dir, env, nil, nil, "-c", "core.splitIndex=false", "read-tree", head); err != nil {
			return "", err
		}
	default:
		return "", err
	}
	args := []string{"-c", "core.splitIndex=false", "add", "-A", "--", "."}
	if rel, err := filepath.Rel(dir, temp); err == nil && inside(dir, temp) {
		args = append(args, ":(top,exclude,literal)"+filepath.ToSlash(rel))
	}
	if err := executeGit(ctx, dir, env, nil, nil, args...); err != nil {
		return "", err
	}
	var out bytes.Buffer
	err = executeGit(ctx, dir, env, nil, &out, "-c", "core.splitIndex=false", "write-tree")
	return strings.TrimSpace(out.String()), err
}

func writeSnapshotFile(ctx context.Context, path string, input io.Reader) error {
	out, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	_, err = io.Copy(out, snapshotReader(ctx, input))
	return errors.Join(err, out.Close())
}

func createSnapshotBundle(ctx context.Context, dir, bundle string, m snapshotArchiveManifest) (err error) {
	var token [snapshotNamespaceBytes]byte
	rand.Read(token[:])
	prefix := snapshotRefs + hex.EncodeToString(token[:]) + "/"
	objectIDs := []string{m.HeadSHA, m.WIPSHA}
	names := []string{"head", "wip"}
	if err := runGit(ctx, dir, "merge-base", "--is-ancestor", m.BaseSHA, m.HeadSHA); err != nil {
		var status *exec.ExitError
		if !errors.As(err, &status) || status.ExitCode() != 1 {
			return err
		}
		// A reset or rebase can move HEAD off the recorded base history.
		names, objectIDs = append(names, "base"), append(objectIDs, m.BaseSHA)
	}
	var refs []string
	var updates strings.Builder
	for i, name := range names {
		if objectIDs[i] != "" {
			ref := prefix + name
			refs = append(refs, ref)
			fmt.Fprintf(&updates, "create %s %s\n", ref, objectIDs[i])
		}
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		for _, ref := range refs {
			err = errors.Join(err, runGit(cleanup, dir, "update-ref", "--no-deref", "-d", ref))
		}
	}()
	if err := executeGit(ctx, dir, nil, strings.NewReader(updates.String()), nil, "update-ref", "--stdin"); err != nil {
		return err
	}
	args := []string{"-c", "pack.threads=1", "bundle", "create", bundle}
	if err := runGit(ctx, dir, append(args, refs...)...); err != nil {
		return err
	}
	return normalizeSnapshotBundle(bundle, prefix, m)
}

func (p *Provider) RestoreSnapshot(ctx context.Context, dstDir string, r io.Reader, supplied spi.SnapshotManifest, opts spi.SnapshotRestoreOptions) (spi.PreparedWorkspace, error) {
	var empty spi.PreparedWorkspace
	if dstDir == "" {
		return empty, errors.New("snapshot restore destination is required")
	}
	dst, err := canonicalDestination(dstDir)
	if err != nil {
		return empty, err
	}
	if err := p.checkAllowed(dst); err != nil {
		return empty, err
	}
	lock := p.lockForRepo("worktree:" + dst)
	lock.Lock()
	defer lock.Unlock()
	existed, err := emptySnapshotDestination(dst)
	if err != nil {
		return empty, err
	}
	temp, err := p.snapshotStaging()
	if err != nil {
		return empty, err
	}
	defer os.RemoveAll(temp)
	m, err := readSnapshotArchive(ctx, r, temp)
	if err != nil {
		return empty, err
	}
	if err := m.validate(p.Name(), supplied); err != nil {
		return empty, err
	}
	bundle := filepath.Join(temp, snapshotBundleName)
	refs, err := verifySnapshotBundleHeader(bundle, m)
	if err != nil {
		return empty, err
	}

	// Prepare next to the destination so publishing the complete repository is a
	// single rename even when scratch is on another filesystem.
	parent := filepath.Dir(dst)
	if real, err := canonicalDestination(dst); err != nil || real != dst {
		return empty, errors.New("snapshot restore destination changed")
	}
	if err := os.MkdirAll(parent, 0700); err != nil {
		return empty, err
	}
	work, err := os.MkdirTemp(parent, ".agentd-restore-")
	if err != nil {
		return empty, err
	}
	defer os.RemoveAll(work)
	branch, err := restoreSnapshotRepo(ctx, work, bundle, refs, m, opts)
	if err != nil {
		return empty, err
	}
	if err := ctx.Err(); err != nil {
		return empty, err
	}
	if real, err := canonicalDestination(dst); err != nil || real != dst {
		return empty, errors.New("snapshot restore destination changed")
	}
	if exists, err := emptySnapshotDestination(dst); err != nil || exists != existed {
		return empty, errors.Join(errors.New("snapshot restore destination changed"), err)
	}
	if existed {
		// A rename over an existing directory is unavailable on Windows.
		// Remove only an empty directory and recreate it if publishing fails.
		if err := os.Remove(dst); err != nil {
			return empty, err
		}
	}
	if err := os.Rename(work, dst); err != nil {
		if existed {
			err = errors.Join(err, os.Mkdir(dst, 0700))
		}
		return empty, err
	}
	return spi.PreparedWorkspace{Driver: p.Name(), Path: dst, Branch: branch,
		HeadSHA: m.HeadSHA, BaseSHA: m.BaseSHA, ShadowGit: m.ShadowGit, ManagedWT: true}, nil
}

func emptySnapshotDestination(dir string) (bool, error) {
	f, err := os.Open(dir)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer f.Close()
	if _, err := f.Readdirnames(1); err != io.EOF {
		return false, errors.Join(errors.New("snapshot restore destination is not empty"), err)
	}
	return true, nil
}

func restoreSnapshotRepo(ctx context.Context, dir, bundle string, refs []string, m snapshotArchiveManifest, opts spi.SnapshotRestoreOptions) (string, error) {
	format := "sha1"
	if len(m.HeadSHA) == 64 {
		format = "sha256"
	}
	if err := runGit(ctx, dir, "init", "--template=", "--object-format="+format, "--initial-branch=agentd/restored"); err != nil {
		return "", err
	}
	if err := runGit(ctx, dir, "bundle", "verify", bundle); err != nil {
		return "", err
	}
	args := []string{"-c", "fetch.fsckObjects=true", "fetch", "--no-tags", "--no-write-fetch-head", "--", bundle}
	// Explicit source-only refspecs fetch objects without leaving snapshot refs.
	if err := runGit(ctx, dir, append(args, refs...)...); err != nil {
		return "", err
	}
	for _, sha := range []string{m.HeadSHA, m.BaseSHA, m.WIPSHA} {
		if sha != "" {
			if resolved, err := resolveCommit(ctx, dir, sha); err != nil || resolved != sha {
				return "", fmt.Errorf("snapshot is missing commit %s", sha)
			}
		}
	}
	// A rewritten branch can have a base outside HEAD's history. Keep that
	// commit reachable in the restored repo for later Diff and CheckMerge.
	for _, ref := range refs {
		if strings.HasSuffix(ref, "/base") {
			if err := runGit(ctx, dir, "update-ref", "refs/agentd/base", m.BaseSHA); err != nil {
				return "", err
			}
		}
	}
	branch := opts.Branch
	if branch == "" {
		branch = m.Branch
	}
	if branch == "" {
		branch = "agentd/restored"
	}
	if opts.DetachHead {
		branch = ""
		if err := runGit(ctx, dir, "update-ref", "--no-deref", "HEAD", m.HeadSHA); err != nil {
			return "", err
		}
	} else {
		ref := "refs/heads/" + branch
		if strings.HasPrefix(branch, "-") || branch == "HEAD" {
			return "", fmt.Errorf("invalid restored branch %q", branch)
		}
		if err := runGit(ctx, dir, "check-ref-format", ref); err != nil {
			return "", err
		}
		if err := runGit(ctx, dir, "update-ref", ref, m.HeadSHA); err != nil {
			return "", err
		}
		if err := runGit(ctx, dir, "symbolic-ref", "HEAD", ref); err != nil {
			return "", err
		}
	}
	tree := m.HeadSHA
	if m.HasUncommitted {
		tree = m.WIPSHA
		parent, err := revParse(ctx, dir, "--verify", tree+"^")
		if err != nil || parent != m.HeadSHA {
			return "", errors.New("snapshot WIP commit does not descend from HEAD")
		}
	}
	if err := runGit(ctx, dir, "read-tree", "--reset", "-u", tree); err != nil {
		return "", err
	}
	if m.HasUncommitted {
		// Reset only the index, leaving working files and HEAD at their
		// respective saved states.
		if err := runGit(ctx, dir, "read-tree", m.HeadSHA); err != nil {
			return "", err
		}
	}
	meta := worktreeMeta{BaseSHA: m.BaseSHA, ShadowGit: m.ShadowGit, ManagedWT: true,
		CreatedBranch: branch, DetachedHead: opts.DetachHead, RestoredSnapshot: true}
	return branch, writeJSON(filepath.Join(dir, ".git", worktreeMetadata), &meta)
}
