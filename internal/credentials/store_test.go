package credentials

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/zalando/go-keyring"
)

func TestKeyringIsolationAndLegacyDefault(t *testing.T) {
	keyring.MockInit()
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	const profile = "default"
	const key = "control_plane_token"
	legacy := keyringServicePrefix + profile
	if err := keyring.Set(legacy, key, "legacy"); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(home, ".agentd", "profiles", profile)
	standard := NewStore(profile, dir)
	firstDir := t.TempDir()
	first := NewStore(profile, firstDir)
	alias := NewStore(profile, firstDir+string(filepath.Separator)+".")
	second := NewStore(profile, t.TempDir())
	check := func(store *Store, want string, wantErr error) {
		t.Helper()
		if value, err := store.Get(key); value != want || !errors.Is(err, wantErr) {
			t.Fatalf("get %s = %q, %v; want %q, %v", store.fallbackDir, value, err, want, wantErr)
		}
	}
	check(standard, "legacy", nil)
	check(first, "", ErrNotFound)
	check(second, "", ErrNotFound)
	for _, entry := range []struct {
		store *Store
		value string
	}{{first, "first"}, {second, "second"}, {standard, "new"}} {
		if err := entry.store.Set(key, entry.value); err != nil {
			t.Fatal(err)
		}
	}
	check(alias, "first", nil)
	check(second, "second", nil)
	check(standard, "new", nil)
	if err := alias.Delete(key); err != nil {
		t.Fatal(err)
	}
	check(first, "", ErrNotFound)
	check(second, "second", nil)
	if value, err := keyring.Get(legacy, key); value != "legacy" || err != nil {
		t.Fatalf("legacy slot = %q, %v", value, err)
	}
	if err := standard.Delete(key); err != nil {
		t.Fatal(err)
	}
	check(standard, "", ErrNotFound)
	check(second, "second", nil)
}

func TestFileFallback(t *testing.T) {
	keyring.MockInitWithError(errors.New("keychain unavailable"))
	first := NewStore("first", t.TempDir())
	second := NewStore("second", t.TempDir())
	const key = "control_plane_token"
	if err := first.Set(key, "fixture"); err != nil {
		t.Fatal(err)
	}
	if val, err := first.Get(key); val != "fixture" || err != nil {
		t.Fatalf("get = %q, %v", val, err)
	}
	if _, err := second.Get(key); !errors.Is(err, ErrNotFound) {
		t.Fatalf("other profile get: %v", err)
	}
	if runtime.GOOS != "windows" {
		for path, want := range map[string]os.FileMode{first.fallbackDir: 0700, first.fallbackPath(key): 0600} {
			info, err := os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
			if info.Mode().Perm() != want {
				t.Errorf("%s permissions = %o, want %o", path, info.Mode().Perm(), want)
			}
		}
	}
	for i := 0; i < 2; i++ {
		if err := first.Delete(key); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := first.Get(key); !errors.Is(err, ErrNotFound) {
		t.Fatalf("deleted get: %v", err)
	}
	for _, invalid := range []string{"", "../escape", "dir/file", `dir\file`, "file:stream", "\x00", keyringDEK, "VAULT_DEK_V1"} {
		_, getErr := first.Get(invalid)
		for _, err := range []error{first.Set(invalid, "fixture"), getErr, first.Delete(invalid)} {
			if !errors.Is(err, errInvalidKey) {
				t.Errorf("key %q: %v", invalid, err)
			}
		}
	}
}
