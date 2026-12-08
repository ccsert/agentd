package procgroup

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestExecutableSHA256ChecksFileTypeAndPermissions(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "launcher")
	if err := os.WriteFile(path, []byte("abc"), 0700); err != nil {
		t.Fatal(err)
	}
	const expected = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
	if digest, err := ExecutableSHA256(path); err != nil || digest != expected {
		t.Fatalf("digest = %q, error = %v", digest, err)
	}
	if _, err := ExecutableSHA256(dir); err == nil || !strings.Contains(err.Error(), "not a regular file") {
		t.Fatalf("expected regular file check, got %v", err)
	}
	if runtime.GOOS == "windows" {
		return
	}
	if err := os.Chmod(path, 0702); err != nil {
		t.Fatal(err)
	}
	if _, err := ExecutableSHA256(path); err == nil || !strings.Contains(err.Error(), "world-writable") {
		t.Fatalf("expected world-writable rejection, got %v", err)
	}
}
