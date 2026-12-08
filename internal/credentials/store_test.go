package credentials

import (
	"errors"
	"os"
	"runtime"
	"testing"

	"github.com/zalando/go-keyring"
)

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
	for _, invalid := range []string{"", "../escape", "dir/file", `dir\file`, "file:stream", "\x00"} {
		_, getErr := first.Get(invalid)
		for _, err := range []error{first.Set(invalid, "fixture"), getErr, first.Delete(invalid)} {
			if !errors.Is(err, errInvalidKey) {
				t.Errorf("key %q: %v", invalid, err)
			}
		}
	}
}
