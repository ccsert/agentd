package credentials

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/zalando/go-keyring"
)

func TestVaultCredentialsExactAndPrivate(t *testing.T) {
	unsetMasterKey(t)
	keyring.MockInit()
	dir := t.TempDir()
	store := NewStore("fixture", dir)
	const key = "vault:multiline_key"
	const pem = "  -----BEGIN PRIVATE KEY-----\nprivate fake key  \n-----END PRIVATE KEY-----\n\n"
	if _, err := store.Get(key); !errors.Is(err, ErrNotFound) {
		t.Fatalf("initial read: %v", err)
	}
	for name, value := range map[string]string{key: pem, "vault:__salt__": " \x00\x01\n"} {
		if err := store.Set(name, value); err != nil {
			t.Fatal(err)
		}
		if got, err := store.Get(name); got != value || err != nil {
			t.Fatalf("credential did not round-trip: %v", err)
		}
	}
	vaultDir := filepath.Join(dir, "credentials", "vault")
	for path, want := range map[string]os.FileMode{
		vaultDir: 0o700, filepath.Join(vaultDir, "multiline_key.secret"): 0o600, filepath.Join(vaultDir, "__salt__.secret"): 0o600,
	} {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		if runtime.GOOS != "windows" && info.Mode().Perm() != want {
			t.Fatalf("%s permissions = %o, want %o", path, info.Mode().Perm(), want)
		}
	}
	for range 2 {
		if err := store.Delete(key); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.Get(key); !errors.Is(err, ErrNotFound) {
		t.Fatalf("deleted read: %v", err)
	}
	for _, key := range []string{"vault:", "vault:../secret", "vault:UPPER", "vault:_hidden", "vault:key.extra", "vault:a\n"} {
		if err := store.Set(key, "secret"); !errors.Is(err, errInvalidKey) {
			t.Fatalf("invalid set of %q: %v", key, err)
		}
		if _, err := store.Get(key); !errors.Is(err, errInvalidKey) {
			t.Fatalf("invalid read of %q: %v", key, err)
		}
		if err := store.Delete(key); !errors.Is(err, errInvalidKey) {
			t.Fatalf("invalid delete of %q: %v", key, err)
		}
	}
}
