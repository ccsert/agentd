package app

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"agentd.dev/agentd/internal/credentials"
	"agentd.dev/agentd/internal/spi"
)

func TestProfileRepositoryCredentialResolution(t *testing.T) {
	dir := t.TempDir()
	store := credentials.NewStore("repo-credential-test", dir)
	resolver := storeRepoCredentialResolver{store: store}
	if err := store.Set("vault:private", `{"username":"private-user","password":"private-token"}`); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "credentials", "repo-regular.secret"), []byte("raw-token"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ ref, user, password string }{
		{"vault:private", "private-user", "private-token"},
		{"private", "private-user", "private-token"},
		{"regular", "git", "raw-token"},
	} {
		creds, err := resolver.ResolveRepoCredentials(t.Context(), tc.ref, "https://repo.invalid")
		if err != nil || creds.Username != tc.user || creds.Password != tc.password {
			t.Fatalf("credential resolution failed for %q: %v", tc.ref, err)
		}
	}
	if _, err := resolver.ResolveRepoCredentials(t.Context(), "absent", ""); !errors.Is(err, spi.ErrRepoCredentialNotFound) {
		t.Fatalf("unknown ref: %v", err)
	}
	for _, ref := range []string{"", "..", "dir/entry", `dir\entry`, "vault:../secret", "vault:__salt__", "x:y"} {
		if _, err := resolver.ResolveRepoCredentials(t.Context(), ref, ""); err == nil || errors.Is(err, spi.ErrRepoCredentialNotFound) {
			t.Fatalf("invalid ref %q: %v", ref, err)
		}
	}
}
