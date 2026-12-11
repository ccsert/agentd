package vault

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/credentials"
	"github.com/zalando/go-keyring"
)

const testPEM = "-----BEGIN PRIVATE KEY-----\nprivate fixture bytes  \n-----END PRIVATE KEY-----\n\n"

func TestMain(m *testing.M) {
	if err := os.Unsetenv("AGENTD_MASTER_KEY"); err != nil {
		panic(err)
	}
	keyring.MockInitWithError(errors.New("test keyring unavailable"))
	os.Exit(m.Run())
}

func testConfig(t *testing.T) config.Config {
	t.Helper()
	return config.Config{Profile: "testing", DataDir: t.TempDir()}
}

func mustSet(t *testing.T, cfg config.Config, req SetRequest) SecretSummary {
	t.Helper()
	meta, err := Set(cfg, req)
	if err != nil {
		t.Fatal(err)
	}
	return meta
}

func checkMode(t *testing.T, path string, want os.FileMode) {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "windows" && info.Mode().Perm() != want {
		t.Fatalf("%s permissions = %o, want %o", path, info.Mode().Perm(), want)
	}
}

func TestVaultLifecycleAndProfileIsolation(t *testing.T) {
	cfg, other := testConfig(t), testConfig(t)
	other.Profile = "other"
	req := SetRequest{Name: "github-token", Value: testPEM, Description: "authentication",
		AllowedRuntimes: []string{" runtime-b ", "", "runtime-a", "runtime-b"}, AllowedHosts: []string{" github.com ", "github.com"},
		Tags: []string{"shared", " preferred", "shared"},
	}
	first := mustSet(t, cfg, req)
	isolated := mustSet(t, other, req)
	if first.Name != req.Name || first.Description != req.Description || first.EnvVar != "GITHUB_TOKEN" ||
		first.Placeholder != "{{agentd:secret:github-token}}" || !first.IsSet || first.Version != 1 ||
		first.CreatedAt.IsZero() || !first.CreatedAt.Equal(first.UpdatedAt) ||
		len(first.Fingerprint) != len("hmac:")+12 || !strings.HasPrefix(first.Fingerprint, "hmac:") || first.Fingerprint == isolated.Fingerprint {
		t.Fatalf("initial metadata = %+v", first)
	}
	if !slices.Equal(first.AllowedRuntimes, []string{"runtime-a", "runtime-b"}) || !slices.Equal(first.AllowedHosts, []string{"github.com"}) ||
		!slices.Equal(first.Tags, []string{"preferred", "shared"}) {
		t.Fatalf("noncanonical metadata: %+v", first)
	}
	if AuthorizeForRun(first.SecretMeta, "runtime-a") != nil || !errors.Is(AuthorizeForRun(first.SecretMeta, "unknown"), ErrUnauthorizedRuntime) ||
		AuthorizeForRun(SecretMeta{}, "unknown") != nil {
		t.Fatal("unexpected runtime authorization")
	}
	if meta, value, err := Reveal(cfg, req.Name); err != nil || value != testPEM || meta.Fingerprint != first.Fingerprint {
		t.Fatalf("initial reveal: %v", err)
	}
	indexPath := filepath.Join(cfg.DataDir, "vault-index.json")
	checkMode(t, indexPath, 0o600)
	checkMode(t, filepath.Join(cfg.DataDir, "credentials", "vault", "__salt__.secret"), 0o600)
	raw, err := os.ReadFile(indexPath)
	if err != nil || strings.Contains(string(raw), "private fixture bytes") {
		t.Fatalf("vault index leaked the value or could not be read: %v", err)
	}
	raw, err = os.ReadFile(filepath.Join(cfg.DataDir, "credentials", "vault", "github-token.secret"))
	if err != nil || !strings.HasPrefix(string(raw), "agentd-aead-v1:") || strings.Contains(string(raw), "private fixture bytes") {
		t.Fatalf("vault credential is missing or is not encrypted: %v", err)
	}
	metaJSON, err := json.Marshal(first)
	if err != nil || strings.Contains(string(metaJSON), "private fixture bytes") {
		t.Fatalf("summary leaked the value: %v", err)
	}
	rotated, err := Rotate(cfg, req.Name, "rotated-value ")
	if err != nil || rotated.Version != 2 || rotated.Fingerprint == first.Fingerprint || !rotated.CreatedAt.Equal(first.CreatedAt) ||
		rotated.UpdatedAt.Before(first.UpdatedAt) || rotated.EnvVar != first.EnvVar || rotated.Description != first.Description ||
		!slices.Equal(rotated.AllowedRuntimes, first.AllowedRuntimes) || !slices.Equal(rotated.AllowedHosts, first.AllowedHosts) || !slices.Equal(rotated.Tags, first.Tags) {
		t.Fatalf("rotation metadata: %+v, %v", rotated, err)
	}
	req.Description, req.Value = "updated", "rotated-value "
	updated := mustSet(t, cfg, req)
	if updated.Version != 3 || updated.Description != "updated" || updated.Fingerprint != rotated.Fingerprint ||
		!updated.CreatedAt.Equal(first.CreatedAt) {
		t.Fatalf("upsert metadata: %+v", updated)
	}
	mustSet(t, cfg, SetRequest{Name: "alpha", Value: "unrelated", Tags: []string{"shared"}})
	mustSet(t, cfg, SetRequest{Name: "another", Value: "different"})
	list, err := List(cfg, "shared")
	if err != nil || len(list) != 2 || list[0].Name != "alpha" || list[1].Name != req.Name || !list[1].IsSet {
		t.Fatalf("filtered list: %+v, %v", list, err)
	}
	if err := Delete(cfg, req.Name); err != nil {
		t.Fatal(err)
	}
	if _, err := GetMeta(cfg, req.Name); !errors.Is(err, ErrSecretNotFound) {
		t.Fatalf("deleted metadata: %v", err)
	}
	if err := Delete(cfg, req.Name); !errors.Is(err, ErrSecretNotFound) {
		t.Fatalf("missing delete: %v", err)
	}
	if _, _, err := Reveal(cfg, req.Name); !errors.Is(err, ErrSecretNotFound) {
		t.Fatalf("deleted reveal: %v", err)
	}
	if _, value, err := Reveal(other, req.Name); err != nil || value != testPEM {
		t.Fatalf("other profile changed: %v", err)
	}
}

func TestVaultValidationAndMissingCredential(t *testing.T) {
	cfg := testConfig(t)
	for _, value := range []string{"", "Upper", "1name", "__salt__", "../key", "a/b", "a.b", "a\n", strings.Repeat("a", 65)} {
		if err := ValidateName(value); err == nil {
			t.Errorf("accepted invalid name %q", value)
		}
	}
	if err := ValidateName(strings.Repeat("a", 64)); err != nil {
		t.Fatal(err)
	}
	for _, value := range []string{"", "lower", "1NAME", "A-B", strings.Repeat("A", 129), "PATH", "HOME", "USER", "LOGNAME", "SHELL", "TERM",
		"TMPDIR", "TEMP", "TMP", "IFS", "ENV", "BASH_ENV", "PROMPT_COMMAND", "PS4", "LD_PRELOAD", "LD_LIBRARY_PATH", "LD_AUDIT", "GCONV_PATH",
		"HOSTALIASES", "LOCALDOMAIN", "RES_OPTIONS", "SYSTEMROOT", "COMSPEC", "PATHEXT", "WINDIR", "DYLD_TEST", "AGENTD_TEST", "LD_TEST"} {
		if err := ValidateEnvVar(value); err == nil {
			t.Errorf("accepted invalid env var %q", value)
		}
	}
	for _, req := range []SetRequest{{Name: "path", Value: "test"}, {Name: "test", Value: "null\x00byte"}, {Name: "test"}, {Name: "test", Value: "x", EnvVar: "LD_AUDIT"}} {
		if _, err := Set(cfg, req); err == nil {
			t.Error("invalid set accepted")
		}
	}
	mustSet(t, cfg, SetRequest{Name: "key", Value: " ", EnvVar: "CUSTOM_1"})
	store := credentials.NewStore(cfg.Profile, cfg.DataDir)
	if err := store.Delete(credentialKey("key")); err != nil {
		t.Fatal(err)
	}
	if meta, err := GetMeta(cfg, "key"); err != nil || meta.IsSet {
		t.Fatalf("missing credential metadata: %+v, %v", meta, err)
	}
	if _, _, err := Reveal(cfg, "key"); !errors.Is(err, ErrSecretNotFound) {
		t.Fatalf("missing credential reveal: %v", err)
	}
	if _, err := Rotate(cfg, "key", "new"); !errors.Is(err, ErrSecretNotFound) {
		t.Fatalf("missing credential rotation: %v", err)
	}
}

func TestVaultConcurrentRotation(t *testing.T) {
	cfg := testConfig(t)
	mustSet(t, cfg, SetRequest{Name: "key", Value: "start"})
	const rotations = 12
	for range rotations {
		t.Run("rotate", func(t *testing.T) {
			t.Parallel()
			if _, err := Rotate(cfg, "key", "update"); err != nil {
				t.Error(err)
			}
		})
	}
	t.Cleanup(func() {
		meta, value, err := Reveal(cfg, "key")
		if err != nil || value != "update" || meta.Version != rotations+1 {
			t.Errorf("lost concurrent update: %+v, %v", meta, err)
		}
	})
}

func TestVaultRecoversInterruptedMutations(t *testing.T) {
	cfg := testConfig(t)
	first := mustSet(t, cfg, SetRequest{Name: "key", Value: "first"})
	v, closeVault, err := openVault(cfg)
	if err != nil {
		t.Fatal(err)
	}
	salt, err := v.salt(false)
	closeVault()
	if err != nil {
		t.Fatal(err)
	}
	stage := func(change pendingChange) {
		t.Helper()
		if err := writeJSON(v.pendingPath(), change); err != nil {
			t.Fatal(err)
		}
	}
	next := first.SecretMeta
	next.Version++
	next.Fingerprint = fingerprint(salt, "key", "second")
	stage(pendingChange{Name: "key", Next: &next})
	if meta, value, err := Reveal(cfg, "key"); err != nil || value != "first" || meta.Version != 1 {
		t.Fatalf("recovered a credential that had not been replaced: %+v, %v", meta, err)
	}
	stage(pendingChange{Name: "key", Next: &next})
	if err := v.store.Set(credentialKey("key"), "second"); err != nil {
		t.Fatal(err)
	}
	if meta, value, err := Reveal(cfg, "key"); err != nil || value != "second" || meta.Version != 2 {
		t.Fatalf("recovery did not update metadata: %+v, %v", meta, err)
	}
	stage(pendingChange{Name: "key"})
	if err := v.store.Delete(credentialKey("key")); err != nil {
		t.Fatal(err)
	}
	if _, err := GetMeta(cfg, "key"); !errors.Is(err, ErrSecretNotFound) {
		t.Fatalf("recovery did not complete delete: %v", err)
	}
	if _, err := os.Stat(v.pendingPath()); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("pending change remains after recovery: %v", err)
	}
}
