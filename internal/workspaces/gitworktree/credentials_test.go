package gitworktree

import (
	"context"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"net/http"
	"net/http/cgi"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

type repoResolverFunc func(context.Context, string, spi.RepoCredentialRequest) (spi.RepoCredentials, error)

func (f repoResolverFunc) ResolveRepoCredentials(ctx context.Context, ref string, req spi.RepoCredentialRequest) (spi.RepoCredentials, error) {
	return f(ctx, ref, req)
}

func TestPreparePrivateRepoHTTP(t *testing.T) {
	for _, scheme := range []string{"http", "https"} {
		t.Run(scheme, func(t *testing.T) {
			p, source := controlsRepo(t)
			p.WithScratchDir(t.TempDir())
			const password = "opaque-repo-password#"
			basic := base64.StdEncoding.EncodeToString([]byte("git:" + password))
			git, err := exec.LookPath("git")
			if err != nil {
				t.Fatal(err)
			}
			backend := &cgi.Handler{Path: git, Args: []string{"http-backend"}, Dir: filepath.Dir(source),
				Env: []string{"GIT_PROJECT_ROOT=" + filepath.Dir(source), "GIT_HTTP_EXPORT_ALL=1"}}
			var advertisements atomic.Int32
			var redirectRequests atomic.Int32
			untrusted := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				redirectRequests.Add(1)
				http.Error(w, "unexpected redirect", http.StatusForbidden)
			}))
			defer untrusted.Close()
			forwardTo := untrusted.URL + "/forwarded"
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != "Basic "+basic {
					http.Error(w, "authorization required", http.StatusUnauthorized)
					return
				}
				if strings.HasPrefix(r.URL.Path, "/redirect/") {
					http.Redirect(w, r, forwardTo, http.StatusTemporaryRedirect)
					return
				}
				if r.URL.Query().Get("service") == "git-upload-pack" {
					advertisements.Add(1)
				}
				backend.ServeHTTP(w, r)
			})
			server := httptest.NewUnstartedServer(handler)
			var ca string
			if scheme == "https" {
				server.StartTLS()
				ca = string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw}))
			} else {
				server.Start()
			}
			defer server.Close()
			p.WithRepoCredentialResolver(repoResolverFunc(func(_ context.Context, ref string, req spi.RepoCredentialRequest) (spi.RepoCredentials, error) {
				if ref != "private" || req.Purpose != spi.RepoRead || !strings.HasPrefix(req.RemoteURL, server.URL+"/") {
					return spi.RepoCredentials{}, errors.New("unexpected repository credential lookup")
				}
				return spi.RepoCredentials{Password: password, CABundlePEM: ca, RemoteURL: req.RemoteURL, Purposes: []spi.RepoCredentialPurpose{spi.RepoRead}, ExpiresAt: time.Now().Add(time.Minute)}, nil
			}))
			remote := server.URL + "/" + filepath.Base(source)
			worktree, err := p.Prepare(t.Context(), "private", &pb.WorkspaceSpec{RepoUrl: remote, RepoCredentialsRef: " private "})
			if err != nil {
				t.Fatal(err)
			}
			if advertisements.Load() < 3 || worktree.WriteConflictKey != "dir:"+worktree.Path {
				t.Fatalf("expected authenticated clone, fetch and ls-remote with conflict key, got %d requests and %+v", advertisements.Load(), worktree)
			}
			config, err := os.ReadFile(filepath.Join(p.repoCacheDir, shortHash(remote)+".git", "config"))
			if err != nil {
				t.Fatal(err)
			}
			if strings.Contains(string(config), basic) || strings.Contains(string(config), password) || !strings.Contains(string(config), remote) {
				t.Fatal("cached Git config did not preserve the clean remote")
			}

			t.Setenv("GIT_TRACE_CURL", "1")
			t.Setenv("GIT_TRACE_REDACT", "0")
			_, err = p.Prepare(t.Context(), "redirect", &pb.WorkspaceSpec{
				RepoUrl: server.URL + "/redirect/repo", RepoCredentialsRef: "private",
			})
			if err == nil || strings.Contains(err.Error(), basic) || strings.Contains(err.Error(), password) || redirectRequests.Load() != 0 {
				t.Fatal("authenticated redirect was followed or its error was not scrubbed")
			}
			staging, err := p.stagingDir()
			if err != nil {
				t.Fatal(err)
			}
			entries, err := os.ReadDir(staging)
			if err != nil || len(entries) != 0 {
				t.Fatalf("credential staging after success and error: %v, %v", entries, err)
			}
		})
	}
}

func TestPrepareRepositoryCredentialReferenceFailsClosed(t *testing.T) {
	for _, tc := range []struct {
		name     string
		resolver spi.RepoCredentialResolver
		want     string
	}{
		{name: "missing resolver", want: "requires a configured resolver"},
		{name: "empty credentials", resolver: repoResolverFunc(func(context.Context, string, spi.RepoCredentialRequest) (spi.RepoCredentials, error) {
			return spi.RepoCredentials{}, nil
		}), want: "returned no credentials"},
		{name: "resolver error", resolver: repoResolverFunc(func(context.Context, string, spi.RepoCredentialRequest) (spi.RepoCredentials, error) {
			return spi.RepoCredentials{}, errors.New("private resolver error")
		}), want: "could not resolve"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, _ := fixture(t)
			p.WithRepoCredentialResolver(tc.resolver)
			_, err := p.Prepare(t.Context(), "closed", &pb.WorkspaceSpec{RepoUrl: "https://127.0.0.1:1/repo", RepoCredentialsRef: "private"})
			if err == nil || !strings.Contains(err.Error(), tc.want) || strings.Contains(err.Error(), "private resolver error") {
				t.Fatal("repository credential reference failed without the expected scrubbed diagnostic")
			}
		})
	}
}

func TestWorktreeCanonicalWriteConflictKey(t *testing.T) {
	p, source := controlsRepo(t)
	root, err := canonicalDir(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(t.TempDir(), "alias")
	if err := os.Symlink(root, link); err != nil {
		t.Skip(err)
	}
	spec := &pb.WorkspaceSpec{LocalPath: source, WorktreePath: filepath.Join(link, "target")}
	key, err := p.WriteConflictKey(t.Context(), spec)
	if err != nil || key != "dir:"+filepath.Join(root, "target") {
		t.Fatalf("explicit worktree key = %q, %v", key, err)
	}
	prepared, err := p.Prepare(t.Context(), "target", spec)
	if err != nil || prepared.WriteConflictKey != key {
		t.Fatalf("prepared worktree = %+v, %v", prepared, err)
	}
	spec.ReuseExistingWorktree = true
	reused, err := p.Prepare(t.Context(), "reused", spec)
	if err != nil || reused.WriteConflictKey != key {
		t.Fatalf("reused worktree = %+v, %v", reused, err)
	}
	auto := &pb.WorkspaceSpec{LocalPath: source}
	autoKey, err := p.WriteConflictKey(t.Context(), auto)
	if err != nil || autoKey != "" {
		t.Fatalf("automatic worktree key before Prepare = %q, %v", autoKey, err)
	}
	first, err := p.Prepare(t.Context(), "shared-session", auto)
	if err != nil {
		t.Fatal(err)
	}
	second, err := p.Prepare(t.Context(), "shared-session", auto)
	if err != nil || first.WriteConflictKey != "dir:"+first.Path || second.WriteConflictKey != first.WriteConflictKey {
		t.Fatalf("automatic worktree keys = %q and %q, %v", first.WriteConflictKey, second.WriteConflictKey, err)
	}
}

func TestPrepareSSHCredentialFiles(t *testing.T) {
	p, _ := fixture(t)
	p.WithScratchDir(t.TempDir())
	const key = "fixture-private-key"
	const knownHosts = "fixture-host-pins"
	p.WithRepoCredentialResolver(repoResolverFunc(func(context.Context, string, spi.RepoCredentialRequest) (spi.RepoCredentials, error) {
		return spi.RepoCredentials{SSHPrivateKey: key, SSHKnownHosts: knownHosts, RemoteURL: "git@repo.invalid:project/repo.git", Purposes: []spi.RepoCredentialPurpose{spi.RepoRead}, ExpiresAt: time.Now().Add(time.Minute)}, nil
	}))
	auth, cleanup, err := p.prepareRepoAuth(t.Context(), "private", "git@repo.invalid:project/repo.git")
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	var dir, command string
	for _, entry := range auth.env {
		if value, ok := strings.CutPrefix(entry, "HOME="); ok {
			dir = value
		}
		if value, ok := strings.CutPrefix(entry, "GIT_SSH_COMMAND="); ok {
			command = value
		}
	}
	if dir == "" || strings.Contains(command, key) || !strings.Contains(command, "-o StrictHostKeyChecking=yes") ||
		!strings.Contains(command, "UserKnownHostsFile="+filepath.ToSlash(filepath.Join(dir, "known-hosts"))) {
		t.Fatal("SSH command did not isolate key and host trust files")
	}
	for name, want := range map[string]string{"ssh-key": key, "known-hosts": knownHosts} {
		path := filepath.Join(dir, name)
		data, err := os.ReadFile(path)
		if err != nil || string(data) != want {
			t.Fatalf("credential file %q did not contain the expected material: %v", name, err)
		}
		info, err := os.Stat(path)
		if err != nil || (runtime.GOOS != "windows" && info.Mode().Perm() != 0600) {
			t.Fatalf("credential file %q is not private: %v, %v", name, info, err)
		}
	}
	cleanup()
	if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("temporary credentials were not removed: %v", err)
	}
}

func TestProfileCABundleUsedWithoutCredentialRef(t *testing.T) {
	p, _ := fixture(t)
	ca := filepath.Join(t.TempDir(), "profile-ca.pem")
	p.WithCABundlePath(ca)
	auth, cleanup, err := p.prepareRepoAuth(t.Context(), "", "https://repo.invalid/project")
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	if !slices.Contains(auth.env, "GIT_SSL_CAINFO="+ca) {
		t.Fatal("profile CA was not passed to Git")
	}
}

func TestLoopbackHTTPAllowedWithoutCredentialRef(t *testing.T) {
	p, _ := fixture(t)
	auth, cleanup, err := p.prepareRepoAuth(t.Context(), "", "http://127.0.0.1:3000/org/repo.git")
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	if !slices.Contains(auth.env, "GIT_ALLOW_PROTOCOL=http:https") {
		t.Fatalf("expected loopback http to allow http:https, got env %v", auth.env)
	}

	remoteAuth, remoteCleanup, err := p.prepareRepoAuth(t.Context(), "", "http://example.invalid/org/repo.git")
	if !errors.Is(err, spi.ErrRepoCredentialScope) {
		t.Fatalf("expected non-loopback http to be rejected, got %v", err)
	}
	defer remoteCleanup()
	if slices.Contains(remoteAuth.env, "GIT_ALLOW_PROTOCOL=http:https") {
		t.Fatalf("expected non-loopback http without credentials to remain blocked, got env %v", remoteAuth.env)
	}
}

func TestPrepareRunCredentialsFromContext(t *testing.T) {
	p, _ := fixture(t)
	p.WithScratchDir(t.TempDir())
	ctx := spi.WithRunRepoCredentials(t.Context(), map[string]string{
		"repo_auth": `{"username":"git","password":"ephemeral-secret-token","remote_url":"http://127.0.0.1:3000/org/repo.git","purposes":["read"],"expires_at":"2099-01-01T00:00:00Z"}`,
	})
	auth, cleanup, err := p.prepareRepoAuth(ctx, "run_cred:repo_auth", "http://127.0.0.1:3000/org/repo.git")
	if err != nil {
		t.Fatalf("prepareRepoAuth with run_cred failed: %v", err)
	}
	defer cleanup()
	if !slices.Contains(auth.env, "GIT_ALLOW_PROTOCOL=http") {
		t.Fatalf("expected http protocol env, got %v", auth.env)
	}
	if !slices.Contains(auth.secrets, "ephemeral-secret-token") {
		t.Fatalf("expected ephemeral secret to be tracked for redaction, got %v", auth.secrets)
	}

	// Missing key in run_credentials fails closed
	if _, _, err := p.prepareRepoAuth(ctx, "run_cred:missing_key", "http://127.0.0.1:3000/org/repo.git"); err == nil {
		t.Fatal("expected missing run_cred key to fail closed")
	}
}
