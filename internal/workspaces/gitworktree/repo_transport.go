package gitworktree

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"agentd.dev/agentd/internal/spi"
)

const trackingRefspec = "+refs/heads/*:refs/remotes/origin/*"

// A grant is usable only for the provider's literal operation, remote and
// branch. Never interpret a caller-supplied remote as a configured alias.
func (a repoAuth) authorizedArgs(dir string, args []string) ([]string, error) {
	n := len(args)
	if n < 4 || args[n-3] != "--" || a.request.RemoteURL == "" {
		return nil, spi.ErrRepoCredentialScope
	}
	remote := args[n-2]
	if a.home != "" {
		var err error
		remote, err = spi.NormalizeRepoRemote(remote)
		if err != nil {
			return nil, spi.ErrRepoCredentialScope
		}
	}
	if remote != a.request.RemoteURL {
		return nil, spi.ErrRepoCredentialScope
	}
	head, tail := args[:n-3], args[n-1]
	allowed := false
	switch a.request.Purpose {
	case spi.RepoRead:
		allowed = slices.Equal(head, []string{"clone", "--bare", "--no-local"}) && tail == dir ||
			slices.Equal(head, []string{"fetch", "--prune"}) && tail == trackingRefspec ||
			slices.Equal(head, []string{"ls-remote", "--symref"}) && tail == "HEAD"
	case spi.RepoWrite:
		sha, ref, ok := strings.Cut(tail, ":")
		allowed = slices.Equal(head, []string{"push", "--porcelain", "--no-verify", "--no-follow-tags", "--recurse-submodules=no"}) &&
			ok && spi.ValidCommitSHA(sha) && ref == a.request.TargetRef ||
			slices.Equal(head, []string{"ls-remote", "--refs", "--exit-code"}) && tail == a.request.TargetRef
	}
	if !allowed {
		return nil, spi.ErrRepoCredentialScope
	}
	cmd := slices.Clone(args)
	cmd[n-2] = remote
	return cmd, nil
}

func (a repoAuth) run(ctx context.Context, dir string, out io.Writer, args ...string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	cmd, err := a.authorizedArgs(dir, args)
	if err != nil {
		return err
	}
	if a.home == "" {
		return executeGit(ctx, dir, nil, nil, out, cmd...)
	}

	// Recheck after queueing for the repository lock and for each subsequent
	// operation. A request in flight must also stop when the grant expires.
	op := ctx
	if !a.expires.IsZero() {
		if !time.Now().Before(a.expires) {
			return spi.ErrRepoCredentialExpired
		}
		var cancel context.CancelFunc
		op, cancel = context.WithDeadline(ctx, a.expires)
		defer cancel()
	}
	var output bytes.Buffer
	if err = a.network(op, dir, &output, cmd); err == nil {
		if out == nil {
			return nil
		}
		// Only ls-remote returns data to callers. A server-controlled ref may
		// contain a credential echoed back to the client.
		for _, secret := range a.secrets {
			if secret != "" && bytes.Contains(output.Bytes(), []byte(secret)) {
				return errors.New("repository returned sensitive output")
			}
		}
		_, err = output.WriteTo(out)
		return err
	}
	if errors.Is(err, spi.ErrRepoPushUnconfirmed) {
		return spi.ErrRepoPushUnconfirmed
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if errors.Is(op.Err(), context.DeadlineExceeded) {
		return spi.ErrRepoCredentialExpired
	}
	// Git stderr can contain credential material or arbitrary server output.
	return fmt.Errorf("repository %s failed", cmd[0])
}

// No credential-bearing Git process may read the cached repository's config.
// clone and ls-remote run from an empty private directory. For fetch and push,
// a disposable bare repository shares only the cache's object database.
// Rewriting URLs, adding a second push target or configuring a helper in the
// cached repository therefore cannot affect the authenticated transport.
func (a repoAuth) network(ctx context.Context, cache string, out io.Writer, args []string) error {
	if args[0] == "clone" || args[0] == "ls-remote" {
		return executeGitWithOptions(ctx, a.home, a.env, a.options, nil, out, args...)
	}
	format, err := revParse(ctx, cache, "--show-object-format")
	if err != nil || format != "sha1" && format != "sha256" {
		return errors.New("invalid object format")
	}
	objects := filepath.Join(cache, "objects")
	info, err := os.Lstat(objects)
	if err != nil || !info.IsDir() {
		return errors.New("missing cache objects")
	}
	dir, err := os.MkdirTemp(a.home, "transport-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	if err := runGit(ctx, dir, "init", "--bare", "--template=", "--object-format="+format); err != nil {
		return err
	}
	shared := []string{"GIT_OBJECT_DIRECTORY=" + objects}
	var before map[string]string
	if args[0] == "fetch" {
		// Seed tracking tips so repeated fetches negotiate incrementally.
		before, err = trackingRefs(ctx, cache, nil)
		if err != nil {
			return err
		}
		if err = updateTrackingRefs(ctx, dir, shared, nil, before); err != nil {
			return err
		}
	}
	env := append(slices.Clone(a.env), shared...)
	if err := executeGitWithOptions(ctx, dir, env, a.options, nil, out, args...); err != nil {
		// Once dispatched, even a timeout leaves the remote outcome unknown.
		if args[0] == "push" {
			return spi.ErrRepoPushUnconfirmed
		}
		return err
	}
	if args[0] == "push" {
		return nil
	}
	after, err := trackingRefs(ctx, dir, shared)
	if err != nil {
		return err
	}
	return updateTrackingRefs(ctx, cache, nil, before, after)
}

func trackingRefs(ctx context.Context, dir string, env []string) (map[string]string, error) {
	var output bytes.Buffer
	err := executeGit(ctx, dir, env, nil, &output, "for-each-ref", "--format=%(objectname) %(refname) %(symref)", "refs/remotes/origin/", "refs/tags/")
	if err != nil {
		return nil, err
	}
	refs := make(map[string]string)
	for line := range strings.SplitSeq(output.String(), "\n") {
		if line == "" {
			continue
		}
		sha, name, ok := strings.Cut(line, " ")
		ref, symbolic, hasSym := strings.Cut(name, " ")
		if !ok || !hasSym || !spi.ValidCommitSHA(sha) ||
			(!strings.HasPrefix(ref, "refs/remotes/origin/") && !strings.HasPrefix(ref, "refs/tags/")) {
			return nil, errors.New("invalid tracking ref")
		}
		if symbolic == "" {
			refs[ref] = sha
		}
	}
	return refs, nil
}

// Use one compare-and-swap transaction, without following symbolic refs.
// Only prune remote tracking branches. Never delete cached tags.
func updateTrackingRefs(ctx context.Context, dir string, env []string, before, after map[string]string) error {
	var changes bytes.Buffer
	for ref, next := range after {
		switch old := before[ref]; old {
		case next:
		case "":
			fmt.Fprintf(&changes, "create %s\x00%s\x00", ref, next)
		default:
			fmt.Fprintf(&changes, "update %s\x00%s\x00%s\x00", ref, next, old)
		}
	}
	for ref, old := range before {
		if after[ref] == "" && strings.HasPrefix(ref, "refs/remotes/origin/") {
			fmt.Fprintf(&changes, "delete %s\x00%s\x00", ref, old)
		}
	}
	if changes.Len() == 0 {
		return nil
	}
	return executeGit(ctx, dir, env, &changes, nil, "update-ref", "--no-deref", "--stdin", "-z")
}
