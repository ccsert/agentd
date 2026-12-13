package spi

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestNormalizeRepoRemote(t *testing.T) {
	for input, want := range map[string]string{
		"HTTPS://Git.Example.INVALID:443/Team/Repo.git/": "https://git.example.invalid/Team/Repo.git",
		"https://git.invalid:8443/team/仓库":               "https://git.invalid:8443/team/仓库",
		"http://LOCALHOST:80/org/repo/":                  "http://localhost/org/repo",
		"http://127.0.0.1:3020/group/repo":               "http://127.0.0.1:3020/group/repo",
		"http://[0:0:0:0:0:0:0:1]/repo":                  "http://[::1]/repo",
		"ssh://Git.Account@GIT.invalid:22/team/repo/":    "ssh://Git.Account@git.invalid/team/repo",
		"ssh://git@[::1]:2222/team/repo":                 "ssh://git@[::1]:2222/team/repo",
		"git@Host.invalid:Org/project.git/":              "git@host.invalid:Org/project.git",
		"Host.invalid:/org/repo":                         "host.invalid:/org/repo",
		"git@[::1]:Org/repo":                             "git@[::1]:Org/repo",
	} {
		got, err := NormalizeRepoRemote(input)
		if err != nil || got != want {
			t.Errorf("normalize %q: got %q, %v, want %q", input, got, err, want)
		}
		if again, err := NormalizeRepoRemote(got); err != nil || again != got {
			t.Errorf("not idempotent: %q", input)
		}
	}
	for _, raw := range []string{
		"", "not-a-repository", "https://", "https://host", "https://host/", "https://host:0/project", "https://host:65536/project",
		"https://host:/project", "https://:443/project", "https:///repo", "http://git.invalid/org/repo", "http://localhost.invalid/org/repo",
		"https://private-value@git.invalid/org/repo", "https://host/repo?private-value", "https://host/repo#private-value",
		"https://host/repo?", "https://host/repo#", "https://host/repo\n", "https://host//repo", "https://host/repo//",
		"https://host/team/../repo", "https://host/team/./repo", "https://host/team%2Frepo", "https://host/team%5crepo",
		"https://host/team\\repo", "https://host/repo name", "https://host/team/%2e%2e/repo", "file:///tmp/repo", "git://host/org",
		"ssh://git:private-value@host/repo", "ssh://@host/repo", "ssh://-user@host/repo", "user@host:../repo",
		"git@host:", "host::repo", "git@host:repo/./sub", "git@host:-repo", "C:/tmp/project", "C:\\project", "/tmp/repo",
	} {
		got, err := NormalizeRepoRemote(raw)
		if got != "" || !errors.Is(err, ErrRepoCredentialScope) || strings.Contains(err.Error(), "private-value") {
			t.Errorf("unusable remote accepted or echoed: %q", raw)
		}
	}
}

func TestValidateRepoWriteRef(t *testing.T) {
	for _, valid := range []string{"refs/heads/main", "refs/heads/feature/a.b-c_d", "refs/heads/团队/新功能"} {
		if err := ValidateRepoWriteRef(valid); err != nil {
			t.Errorf("valid ref %q: %v", valid, err)
		}
	}
	for _, ref := range []string{"", "main", "HEAD", "refs/tags/v1", "refs/heads/", "refs/heads/HEAD", "refs/heads/-bad",
		"refs/heads//main", "refs/heads/a/", "refs/heads/a//b", "refs/heads/a/b.", "refs/heads/.branch",
		"refs/heads/a/.b", "refs/heads/a..b", "refs/heads/a.lock", "refs/heads/a.lock/b", "refs/heads/a@{b",
		"refs/heads/*", "refs/heads/a?b", "refs/heads/a[1]", "refs/heads/a\\b", "refs/heads/a b", "refs/heads/a\tb",
		"refs/heads/a\nb", "refs/heads/x^", "refs/heads/x~1", "refs/heads/a:refs/heads/b", "+refs/heads/a"} {
		if !errors.Is(ValidateRepoWriteRef(ref), ErrRepoCredentialScope) {
			t.Errorf("accepted ref %q", ref)
		}
	}
}

func TestAuthorizeRepoCredentials(t *testing.T) {
	now := time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC)
	const remote = "https://git.invalid/org/repo.git"
	const branch = "refs/heads/feature/demo"
	grant := RepoCredentials{RemoteURL: "https://GIT.invalid:443/org/repo.git/", Password: "sample", Purposes: []RepoCredentialPurpose{RepoRead, RepoWrite}, ExpiresAt: now.Add(time.Second), WriteRefs: []string{branch}}
	read := RepoCredentialRequest{RemoteURL: remote, Purpose: RepoRead}
	write := RepoCredentialRequest{RemoteURL: remote, Purpose: RepoWrite, TargetRef: branch}
	for _, r := range []RepoCredentialRequest{read, write} {
		if err := grant.Authorize(r, grant.ExpiresAt.Add(-time.Nanosecond)); err != nil {
			t.Fatal(err)
		}
		for _, at := range []time.Time{grant.ExpiresAt, grant.ExpiresAt.Add(time.Hour)} {
			if !errors.Is(grant.Authorize(r, at), ErrRepoCredentialExpired) {
				t.Error("grant accepted after deadline")
			}
		}
	}
	reject := func(c RepoCredentials, r RepoCredentialRequest) {
		t.Helper()
		if err := c.Authorize(r, now); !errors.Is(err, ErrRepoCredentialScope) {
			t.Errorf("expected scope rejection, got %v", err)
		}
	}
	for _, other := range []string{"https://git.invalid:8443/org/repo.git", "https://git.invalid/org/Repo.git", "https://git.invalid/org/repo",
		"https://git.invalid/org/repo.git/next", "https://git.invalid/other/repo.git", "ssh://git.invalid/org/repo.git"} {
		r := read
		r.RemoteURL = other
		reject(grant, r)
	}
	for _, other := range []string{"", "refs/heads/main", branch + "-other", branch + "/child", "refs/heads/feature/*"} {
		r := write
		r.TargetRef = other
		reject(grant, r)
	}
	reject(grant, RepoCredentialRequest{RemoteURL: remote, Purpose: RepoRead, TargetRef: branch})
	for _, modify := range []func(*RepoCredentials){
		func(c *RepoCredentials) { c.ExpiresAt = time.Time{} },
		func(c *RepoCredentials) { c.RemoteURL = "" },
		func(c *RepoCredentials) { c.Purposes = nil; c.WriteRefs = nil },
		func(c *RepoCredentials) { c.Purposes = []RepoCredentialPurpose{RepoRead, "unknown"}; c.WriteRefs = nil },
		func(c *RepoCredentials) { c.WriteRefs = nil },
		func(c *RepoCredentials) { c.WriteRefs = []string{branch, "refs/heads/*"} },
		func(c *RepoCredentials) { c.Purposes = []RepoCredentialPurpose{RepoRead} },
		func(c *RepoCredentials) { c.Password = "" },
		func(c *RepoCredentials) { c.Username = "a:b" },
	} {
		c := grant
		modify(&c)
		reject(c, read)
	}
	readOnly := grant
	readOnly.WriteRefs = nil
	readOnly.Purposes = []RepoCredentialPurpose{RepoRead}
	reject(readOnly, write)
	grant.Purposes = []RepoCredentialPurpose{RepoWrite}
	reject(grant, read)
	grant.Password = ""
	grant.CABundlePEM = "test-ca"
	reject(grant, write)
	ssh := RepoCredentials{RemoteURL: "git@repo.invalid:team/repo", SSHPrivateKey: "test-key", SSHKnownHosts: "test-host", Purposes: []RepoCredentialPurpose{RepoRead}, ExpiresAt: now.Add(time.Hour)}
	if err := ssh.Authorize(RepoCredentialRequest{RemoteURL: "git@REPO.invalid:team/repo/", Purpose: RepoRead}, now); err != nil {
		t.Fatal(err)
	}
	for _, other := range []string{"owner@repo.invalid:team/repo", "git@repo.invalid:/team/repo", "ssh://git@repo.invalid/team/repo"} {
		reject(ssh, RepoCredentialRequest{RemoteURL: other, Purpose: RepoRead})
	}
}

func TestRunRepoCredentialScope(t *testing.T) {
	const remote = "https://git.invalid/team/repo"
	const branch = "refs/heads/feature/x"
	const private = "sensitive-test-marker"
	c := RepoCredentials{RemoteURL: remote, Username: "git", Password: private, Purposes: []RepoCredentialPurpose{RepoRead, RepoWrite}, WriteRefs: []string{branch}, ExpiresAt: time.Now().Add(time.Hour)}
	marshal := func(c RepoCredentials) string {
		buf, err := json.Marshal(c)
		if err != nil {
			t.Fatal(err)
		}
		return string(buf)
	}
	bindings := map[string]string{"repo": marshal(c), "legacy": private, "invalid": "{\"expires_at\":\"" + private + "\"}", "unknown": "{\"" + private + "\":\"data\"}"}
	c.ExpiresAt = time.Now().Add(-time.Hour)
	bindings["expired"] = marshal(c)
	ctx := WithRunRepoCredentials(t.Context(), bindings)
	bindings["repo"] = ""
	req := RepoCredentialRequest{RemoteURL: remote, Purpose: RepoRead}
	got, handled, err := ResolveRunRepoCredentials(ctx, "run_cred:repo", req)
	if !handled || err != nil || got.Password != private {
		t.Fatal("unexpected read grant failure")
	}
	if _, handled, err := ResolveRunRepoCredentials(ctx, "vault:repo", req); handled || err != nil {
		t.Fatal("vault ref captured by run scope")
	}
	for _, tc := range []struct {
		key  string
		req  RepoCredentialRequest
		want error
	}{
		{"repo", RepoCredentialRequest{RemoteURL: remote, Purpose: RepoWrite, TargetRef: branch}, ErrRepoCredentialScope},
		{"repo", RepoCredentialRequest{RemoteURL: remote + "2", Purpose: RepoRead}, ErrRepoCredentialScope},
		{"legacy", req, ErrRepoCredentialScope}, {"invalid", req, ErrRepoCredentialScope}, {"unknown", req, ErrRepoCredentialScope},
		{"expired", req, ErrRepoCredentialExpired}, {"absent", req, ErrRepoCredentialNotFound},
	} {
		value, handled, err := ResolveRunRepoCredentials(ctx, "run_cred:"+tc.key, tc.req)
		if !handled || !value.IsEmpty() || !errors.Is(err, tc.want) || strings.Contains(err.Error(), private) {
			t.Errorf("invalid grant returned or echoed for %s", tc.key)
		}
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, ok, err := ResolveRunRepoCredentials(canceled, "run_cred:repo", req); !ok || !errors.Is(err, context.Canceled) {
		t.Error("cancellation ignored")
	}
}

func TestRepoCredentialJSONHasUnambiguousScope(t *testing.T) {
	for _, raw := range []string{
		`{"password":"fixture","purposes":["read"],"purposes":["write"]}`,
		`{"password":"fixture","remote_url":"first","remote_\u0075rl":"second"}`,
		`{"password":"fixture","REMOTE_URL":"second"}`,
		`{"password":"fixture","expires_at":"not-a-date"}`,
		`{"password":"fixture"} {"password":"other"}`,
		`{"password":"fixture","ignored":"other"}`,
	} {
		creds, err := ParseRepoCredentials(raw)
		if !errors.Is(err, ErrRepoCredentialScope) || !creds.IsEmpty() || strings.Contains(err.Error(), "fixture") {
			t.Fatal("ambiguous credential accepted or echoed")
		}
	}
}
