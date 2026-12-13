package gitworktree

import (
	"context"
	"errors"
	"net/http"
	"net/http/cgi"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestReadGrantRecheckedBeforeTransport(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { requests.Add(1) }))
	defer server.Close()
	remote := server.URL + "/team/repo.git"
	p, _ := fixture(t)
	p.WithScratchDir(t.TempDir())
	g := spi.RepoCredentials{Username: "git", Password: "read-sample", RemoteURL: remote, Purposes: []spi.RepoCredentialPurpose{spi.RepoRead}, ExpiresAt: time.Now().Add(time.Minute)}
	var seen spi.RepoCredentialRequest
	p.WithRepoCredentialResolver(repoResolverFunc(func(_ context.Context, ref string, req spi.RepoCredentialRequest) (spi.RepoCredentials, error) {
		seen = req
		return g, nil
	}))
	// A custom resolver that ignores the request cannot broaden a grant.
	if _, _, err := p.prepareRepoAuth(t.Context(), "grant", remote+"-other"); !errors.Is(err, spi.ErrRepoCredentialScope) {
		t.Fatalf("different repo: %v", err)
	}
	w := spi.RepoCredentialRequest{RemoteURL: remote, Purpose: spi.RepoWrite, TargetRef: "refs/heads/task"}
	if _, _, err := p.prepareRepoAccess(t.Context(), "grant", w); !errors.Is(err, spi.ErrRepoCredentialScope) {
		t.Fatalf("read-only: %v", err)
	}
	if _, _, err := p.prepareRepoAccess(t.Context(), "", w); !errors.Is(err, spi.ErrRepoCredentialScope) {
		t.Fatalf("no credential: %v", err)
	}
	if _, _, err := p.prepareRepoAuth(t.Context(), "grant", ""); !errors.Is(err, spi.ErrRepoCredentialScope) {
		t.Fatalf("missing remote: %v", err)
	}
	auth, cleanup, err := p.prepareRepoAuth(t.Context(), "grant", remote+"/")
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	if seen.RemoteURL != remote || seen.Purpose != spi.RepoRead || seen.TargetRef != "" {
		t.Fatalf("resolver received %v", seen)
	}
	for _, args := range [][]string{
		{"ls-remote", "--symref", "--", remote + "-other", "HEAD"},
		{"ls-remote", "--symref", "--", remote, "refs/heads/other"},
		{"push", "--porcelain", "--no-verify", "--no-follow-tags", "--recurse-submodules=no", "--", remote, strings.Repeat("1", 40) + ":refs/heads/task"},
	} {
		if err := auth.run(t.Context(), auth.home, nil, args...); !errors.Is(err, spi.ErrRepoCredentialScope) {
			t.Fatalf("unexpected grant acceptance: %v", err)
		}
	}
	// Simulate a credential expiring in a queue between resolution and use.
	auth.expires = time.Now().Add(-time.Second)
	if err := auth.run(t.Context(), auth.home, nil, "ls-remote", "--symref", "--", remote, "HEAD"); !errors.Is(err, spi.ErrRepoCredentialExpired) {
		t.Fatalf("expired: %v", err)
	}
	g.ExpiresAt = auth.expires
	if _, _, err := p.prepareRepoAuth(t.Context(), "grant", remote); !errors.Is(err, spi.ErrRepoCredentialExpired) {
		t.Fatalf("expired at prepare: %v", err)
	}
	if requests.Load() != 0 {
		t.Fatalf("rejected calls reached the server: %d", requests.Load())
	}
}

func TestRepositoryGrantExpiresDuringRead(t *testing.T) {
	started := make(chan struct{}, 1)
	finish := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		select {
		case started <- struct{}{}:
		default:
		}
		select {
		case <-finish:
		case <-r.Context().Done():
		}
	}))
	defer server.Close()
	defer close(finish)
	remote := server.URL + "/team/repo.git"
	p, _ := fixture(t)
	p.WithRepoCredentialResolver(repoResolverFunc(func(context.Context, string, spi.RepoCredentialRequest) (spi.RepoCredentials, error) {
		return spi.RepoCredentials{Password: "fixture-value", RemoteURL: remote, Purposes: []spi.RepoCredentialPurpose{spi.RepoRead}, ExpiresAt: time.Now().Add(2 * time.Second)}, nil
	}))
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	auth, cleanup, err := p.prepareRepoAuth(ctx, "grant", remote)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	if err := auth.run(ctx, auth.home, nil, "ls-remote", "--symref", "--", remote, "HEAD"); !errors.Is(err, spi.ErrRepoCredentialExpired) {
		t.Fatalf("in-flight expiry: %v", err)
	}
	select {
	case <-started:
	default:
		t.Fatal("read did not start before credential expiration")
	}
}

func TestAnonymousGitSubprocessIdentity(t *testing.T) {
	p, _ := fixture(t)
	p.WithScratchDir(t.TempDir())
	if _, _, err := p.prepareRepoAuth(t.Context(), "", "git@host.invalid:team/repo"); !errors.Is(err, spi.ErrRepoCredentialScope) {
		t.Fatalf("implicit SSH: %v", err)
	}
	home := t.TempDir()
	if err := os.WriteFile(filepath.Join(home, ".netrc"), []byte("machine 127.0.0.1 login fixture password fixture-only\n"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("HOME", home)
	t.Setenv("CURL_HOME", home)
	t.Setenv("GIT_CONFIG_COUNT", "1")
	t.Setenv("GIT_CONFIG_KEY_0", "http.extraHeader")
	t.Setenv("GIT_CONFIG_VALUE_0", "X-Local-Profile: fixture")
	t.Setenv("GIT_ASKPASS", filepath.Join(home, "local-helper"))
	t.Setenv("SSH_AUTH_SOCK", filepath.Join(home, "local-agent"))
	trace := filepath.Join(home, "trace")
	t.Setenv("GIT_TRACE_CURL", trace)
	var reached, unexpected atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reached.Store(true)
		if r.Header.Get("Authorization") != "" || r.Header.Get("X-Local-Profile") != "" {
			unexpected.Store(true)
		}
		w.Header().Set("WWW-Authenticate", "Basic realm=\"fixture\"")
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer server.Close()
	remote := server.URL + "/team/repo"
	auth, cleanup, err := p.prepareRepoAuth(t.Context(), "", remote)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	for _, env := range gitEnv(auth.env) {
		if strings.Contains(env, home) || strings.HasPrefix(env, "SSH_AUTH_SOCK=") || strings.HasPrefix(env, "GIT_CONFIG_VALUE_") {
			t.Fatal("inherited host state")
		}
	}
	if err := auth.run(t.Context(), home, nil, "ls-remote", "--symref", "--", remote, "HEAD"); err == nil {
		t.Fatal("expected unauthorized remote to reject read")
	}
	if !reached.Load() || unexpected.Load() {
		t.Fatal("expected only anonymous requests")
	}
	if _, err := os.Lstat(trace); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("host trace was used")
	}
}

func TestAuthorizedFetchUsesIsolatedConfigAndPreservesTrackingRefs(t *testing.T) {
	p, source := controlsRepo(t)
	p.WithScratchDir(t.TempDir())
	git, err := exec.LookPath("git")
	if err != nil {
		t.Fatal(err)
	}
	backend := &cgi.Handler{Path: git, Args: []string{"http-backend"}, Dir: filepath.Dir(source), Env: []string{"GIT_PROJECT_ROOT=" + filepath.Dir(source), "GIT_HTTP_EXPORT_ALL=1"}}
	var rerouted atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/unrelated/") {
			rerouted.Store(true)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if r.Header.Get("Authorization") == "" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		backend.ServeHTTP(w, r)
	}))
	defer server.Close()
	url := server.URL + "/" + filepath.Base(source)
	spec := &pb.WorkspaceSpec{RepoUrl: url + "/", RepoCredentialsRef: "grant"}
	p.WithRepoCredentialResolver(repoResolverFunc(func(context.Context, string, spi.RepoCredentialRequest) (spi.RepoCredentials, error) {
		return spi.RepoCredentials{Password: "test-only", RemoteURL: url, Purposes: []spi.RepoCredentialPurpose{spi.RepoRead}, ExpiresAt: time.Now().Add(time.Minute)}, nil
	}))
	fixtureGit(t, source, "branch", "retired")
	first, err := p.Prepare(t.Context(), "first", spec)
	if err != nil {
		t.Fatal(err)
	}
	cache, err := commonDir(t.Context(), first.Path)
	if err != nil {
		t.Fatal(err)
	}
	if first.RepositoryBinding != cacheBinding(filepath.Base(cache), url) || first.RepositoryBinding == "" {
		t.Fatal("unexpected normalized repository binding")
	}
	if got := fixtureGit(t, cache, "config", "--get", "remote.origin.url"); got != url {
		t.Fatalf("recorded origin = %q", got)
	}
	if _, err := resolveCommit(t.Context(), cache, "refs/remotes/origin/retired"); err != nil {
		t.Fatal(err)
	}
	fixtureGit(t, cache, "config", "url."+server.URL+"/unrelated/.insteadOf", url)
	fixtureGit(t, source, "branch", "-D", "retired")
	fixtureGit(t, source, "commit", "--allow-empty", "-m", "second")
	fixtureGit(t, source, "tag", "second")
	fixtureGit(t, source, "branch", "feature/next")
	second, err := p.Prepare(t.Context(), "second", spec)
	if err != nil {
		t.Fatal(err)
	}
	if second.BaseSHA == first.BaseSHA || second.BaseSHA != fixtureGit(t, source, "rev-parse", "HEAD") || rerouted.Load() {
		t.Fatal("cached config changed the fetch destination or stale tip was returned")
	}
	if _, err := resolveCommit(t.Context(), cache, "refs/remotes/origin/retired"); err == nil {
		t.Fatal("retired branch still tracked")
	}
	for _, name := range []string{"refs/remotes/origin/feature/next", "refs/tags/second"} {
		if got, err := resolveCommit(t.Context(), cache, name); err != nil || got != second.BaseSHA {
			t.Fatalf("missing tracking ref %s: %v", name, err)
		}
	}
	// An advertised branch containing the sample password must not become a
	// diagnostic or escape to higher layers as the default branch.
	fixtureGit(t, source, "checkout", "-b", "branch-test-only")
	if _, err := p.Prepare(t.Context(), "echo", spec); err == nil || strings.Contains(err.Error(), "test-only") {
		t.Fatal("sensitive remote output was accepted or printed")
	}
	entries, err := os.ReadDir(filepath.Join(p.scratchDir, "staging"))
	if err != nil || len(entries) != 0 {
		t.Fatalf("temporary transport retained: %v", err)
	}
}

func TestWriteTransportOnlyAcceptsBoundUpdateAndReadback(t *testing.T) {
	const remote = "https://repo.invalid/org/project.git"
	const branch = "refs/heads/task"
	auth := repoAuth{home: t.TempDir(), request: spi.RepoCredentialRequest{
		RemoteURL: remote, Purpose: spi.RepoWrite, TargetRef: branch,
	}}
	id := strings.Repeat("a", 40)
	for _, tc := range []struct {
		refspec string
		allowed bool
	}{
		{id + ":" + branch, true},
		{"HEAD:" + branch, false},
		{"+" + id + ":" + branch, false},
		{":" + branch, false},
		{id + ":refs/heads/other", false},
		{id + ":refs/tags/task", false},
		{strings.Repeat("0", 40) + ":" + branch, false},
	} {
		_, err := auth.authorizedArgs("", []string{"push", "--porcelain", "--no-verify", "--no-follow-tags", "--recurse-submodules=no", "--", remote, tc.refspec})
		if tc.allowed != (err == nil) {
			t.Fatalf("incorrect update scope for %q", tc.refspec)
		}
	}
	for _, ref := range []string{branch, "refs/heads/other", "refs/heads/*", "HEAD"} {
		_, err := auth.authorizedArgs("", []string{"ls-remote", "--refs", "--exit-code", "--", remote, ref})
		if (ref == branch) != (err == nil) {
			t.Fatalf("incorrect readback scope for %q", ref)
		}
	}
}
