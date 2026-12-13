package gitworktree

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"path/filepath"
	"strings"

	"agentd.dev/agentd/internal/spi"
)

var _ spi.WorkspacePusher = (*Provider)(nil)

// Bind the cache directory and full normalized remote, including any SSH user.
// The public workspace summary deliberately omits the latter.
func repoBinding(remote string) string {
	canonical, err := spi.NormalizeRepoRemote(remote)
	if err != nil {
		return ""
	}
	return cacheBinding(shortHash(remote)+".git", canonical)
}

func cacheBinding(name, canonical string) string {
	sum := sha256.Sum256([]byte(name + "\x00" + canonical))
	return hex.EncodeToString(sum[:])
}

// PushWorkspace permits exactly one non-forced branch update. Resolve HEAD
// before dispatch but send the pinned object, not a branch that may move.
func (p *Provider) PushWorkspace(ctx context.Context, request spi.WorkspacePush) (string, error) {
	if !spi.ValidCommitSHA(request.HeadSHA) || request.SessionID == "" || request.RepositoryBinding == "" {
		return "", spi.ErrRepoPushSource
	}
	if strings.TrimSpace(request.CredentialsRef) == "" || strings.HasPrefix(strings.TrimSpace(request.CredentialsRef), "run_cred:") ||
		spi.ValidateRepoWriteRef(request.TargetRef) != nil {
		return "", spi.ErrRepoCredentialScope
	}
	dir := request.Workdir
	dirLock := p.lockForRepo("worktree:" + dir)
	if err := dirLock.lockContext(ctx); err != nil {
		return "", err
	}
	defer dirLock.Unlock()
	if actual, err := canonicalDir(dir); err != nil || actual != dir || p.checkAllowed(dir) != nil {
		return "", spi.ErrRepoPushSource
	}
	cache, err := canonicalDir(p.repoCacheDir)
	if err != nil {
		return "", spi.ErrRepoPushSource
	}
	repo, err := commonDir(ctx, dir)
	if err != nil || filepath.Dir(repo) != cache {
		return "", spi.ErrRepoPushSource
	}
	lock := p.lockForRepo(repo)
	if err := lock.lockContext(ctx); err != nil {
		return "", err
	}
	defer lock.Unlock()
	meta, managed, err := p.managedMetadata(ctx, dir, repo)
	if err != nil || !managed || !meta.ManagedWT || meta.ShadowGit || meta.RestoredSnapshot || meta.SessionID != request.SessionID {
		return "", spi.ErrRepoPushSource
	}
	origin, err := gitText(ctx, repo, "config", "--local", "--no-includes", "--get-all", "remote.origin.url")
	if err != nil {
		return "", spi.ErrRepoPushSource
	}
	remote, err := spi.NormalizeRepoRemote(origin)
	if err != nil || cacheBinding(filepath.Base(repo), remote) != request.RepositoryBinding {
		return "", spi.ErrRepoPushSource
	}
	sha, err := resolveCommit(ctx, dir, "HEAD")
	if err != nil || sha != request.HeadSHA {
		return "", spi.ErrRepoPushSource
	}
	grant := spi.RepoCredentialRequest{RemoteURL: remote, Purpose: spi.RepoWrite, TargetRef: request.TargetRef}
	auth, cleanup, err := p.prepareRepoAccess(ctx, request.CredentialsRef, grant)
	if err != nil {
		for _, safe := range []error{spi.ErrRepoCredentialExpired, spi.ErrRepoCredentialNotFound, context.Canceled, context.DeadlineExceeded} {
			if errors.Is(err, safe) {
				return "", safe
			}
		}
		return "", spi.ErrRepoCredentialScope
	}
	defer cleanup()
	if err := auth.run(ctx, repo, nil, "push", "--porcelain", "--no-verify", "--no-follow-tags", "--recurse-submodules=no", "--", remote, sha+":"+request.TargetRef); err != nil {
		if errors.Is(err, spi.ErrRepoCredentialExpired) {
			return "", spi.ErrRepoCredentialExpired
		}
		if errors.Is(err, spi.ErrRepoCredentialScope) {
			return "", spi.ErrRepoCredentialScope
		}
		return "", spi.ErrRepoPushUnconfirmed
	}
	var answer strings.Builder
	if err := auth.run(ctx, repo, &answer, "ls-remote", "--refs", "--exit-code", "--", remote, request.TargetRef); err != nil {
		return "", spi.ErrRepoPushUnconfirmed
	}
	actual, ref, ok := strings.Cut(strings.TrimSuffix(answer.String(), "\n"), "\t")
	if !ok || actual != sha || ref != request.TargetRef {
		return "", spi.ErrRepoPushUnconfirmed
	}
	return actual, nil
}
