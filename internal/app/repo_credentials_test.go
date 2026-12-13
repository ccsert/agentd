package app

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"agentd.dev/agentd/internal/credentials"
	"agentd.dev/agentd/internal/spi"
	"github.com/zalando/go-keyring"
)

func TestProfileRepositoryCredentialResolution(t *testing.T) {
	keyring.MockInit()
	t.Setenv("AGENTD_MASTER_KEY", strings.Repeat("01", 32))
	dir := t.TempDir()
	store := credentials.NewStore("repo-credential-test", dir)
	resolver := storeRepoCredentialResolver{store: store}
	const remote = "https://repo.invalid/org/main.git"
	const branch = "refs/heads/feature/check"
	req := spi.RepoCredentialRequest{RemoteURL: remote, Purpose: spi.RepoRead}
	grant := spi.RepoCredentials{
		Username: "private-user", Password: "private-token", RemoteURL: "https://REPO.invalid:443/org/main.git/",
		Purposes: []spi.RepoCredentialPurpose{spi.RepoRead}, ExpiresAt: time.Now().Add(time.Hour),
	}
	save := func(key string, c spi.RepoCredentials) {
		t.Helper()
		b, err := json.Marshal(c)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Set(key, string(b)); err != nil {
			t.Fatal(err)
		}
	}
	save("vault:private", grant)
	if err := os.WriteFile(filepath.Join(dir, "credentials", "repo-regular.secret"), []byte("raw-token"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, ref := range []string{"vault:private", "private"} {
		creds, err := resolver.ResolveRepoCredentials(t.Context(), ref, req)
		if err != nil || creds.Username != grant.Username || creds.Password != grant.Password {
			t.Fatalf("credential resolution failed for %q: %v", ref, err)
		}
	}
	if _, err := resolver.ResolveRepoCredentials(t.Context(), "absent", req); !errors.Is(err, spi.ErrRepoCredentialNotFound) {
		t.Fatalf("unknown ref: %v", err)
	}
	for _, ref := range []string{"", "..", "dir/entry", "dir\\entry", "vault:../secret", "vault:__salt__", "x:y", "run_cred:private"} {
		if _, err := resolver.ResolveRepoCredentials(t.Context(), ref, req); err == nil || errors.Is(err, spi.ErrRepoCredentialNotFound) {
			t.Fatalf("invalid ref %q: %v", ref, err)
		}
	}
	checkDenied := func(ctx context.Context, ref string, request spi.RepoCredentialRequest, want error) {
		t.Helper()
		got, err := resolver.ResolveRepoCredentials(ctx, ref, request)
		if !errors.Is(err, want) || !got.IsEmpty() || strings.Contains(err.Error(), "private-token") {
			t.Fatalf("ref %q: expected safe error %v and no credentials", ref, want)
		}
	}
	checkDenied(t.Context(), "regular", req, spi.ErrRepoCredentialScope)
	checkDenied(t.Context(), "private", spi.RepoCredentialRequest{RemoteURL: remote + "/other", Purpose: spi.RepoRead}, spi.ErrRepoCredentialScope)
	write := spi.RepoCredentialRequest{RemoteURL: remote, Purpose: spi.RepoWrite, TargetRef: branch}
	checkDenied(t.Context(), "private", write, spi.ErrRepoCredentialScope)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	checkDenied(ctx, "private", req, context.Canceled)
	// A present but expired repo-* binding must not fall through to a second identity.
	stale := grant
	stale.ExpiresAt = time.Now().Add(-time.Second)
	save("repo-private", stale)
	checkDenied(t.Context(), "private", req, spi.ErrRepoCredentialExpired)
	grant.Purposes = []spi.RepoCredentialPurpose{spi.RepoWrite}
	grant.WriteRefs = []string{branch}
	save("vault:writer", grant)
	if creds, err := resolver.ResolveRepoCredentials(t.Context(), "vault:writer", write); err != nil || creds.Password != grant.Password {
		t.Fatalf("write grant: %v", err)
	}
	checkDenied(t.Context(), "vault:writer", req, spi.ErrRepoCredentialScope)
	write.TargetRef += "2"
	checkDenied(t.Context(), "vault:writer", write, spi.ErrRepoCredentialScope)
}
