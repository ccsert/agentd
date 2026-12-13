package cli

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"

	"agentd.dev/agentd/internal/config"
)

func openTestDaemonWriter(t *testing.T, path string, limit int64) *rotatingLogWriter {
	t.Helper()
	w, err := newRotatingLogWriter(path, limit)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := w.Close(); err != nil {
			t.Error(err)
		}
	})
	return w
}

func assertDaemonLogClosed(t *testing.T, f *os.File) {
	t.Helper()
	// Stat can return ERROR_INVALID_HANDLE on Windows. A second Close
	// checks the Go file's closed state without relying on a platform error.
	if err := f.Close(); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("expected closed log handle for %q, got %v", f.Name(), err)
	}
}

func TestDaemonLogProfileRotation(t *testing.T) {
	const limit = 10 << 20
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	open := func(profile string) *rotatingLogWriter {
		t.Helper()
		cfg, err := config.DefaultConfig(profile)
		if err != nil {
			t.Fatal(err)
		}
		want := filepath.Join(home, ".agentd", "profiles", profile, "logs", "agentd.log")
		if cfg.EffectiveLogFilePath() != want {
			t.Fatalf("unexpected log path for %q: %q", profile, cfg.EffectiveLogFilePath())
		}
		return openTestDaemonWriter(t, want, daemonLogMaxBytes)
	}
	first, second := open("first"), open("second")
	appendDaemonLog(t, second, "second profile\n")
	block := bytes.Repeat([]byte("a"), limit)
	block[len(block)-1] = '\n'
	for _, generation := range []byte{'A', 'B', 'C'} {
		block[0] = generation
		if n, err := first.Write(block); err != nil || n != limit {
			t.Fatalf("generation %c: wrote %d, %v", generation, n, err)
		}
		if generation == 'A' {
			if _, err := os.Stat(first.path + ".1"); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("rotated at exactly 10 MiB: %v", err)
			}
		}
	}
	old := first.file
	appendDaemonLog(t, first, "first profile\n")
	assertDaemonLogClosed(t, old)
	for suffix, generation := range map[string]byte{".1": 'C', ".2": 'B'} {
		path := first.path + suffix
		got, err := os.ReadFile(path)
		block[0] = generation
		if err != nil || !bytes.Equal(got, block) {
			t.Fatalf("backup %s: expected generation %c, got %d bytes, %v", suffix, generation, len(got), err)
		}
		assertLogMode(t, path, 0o600)
	}
	for writer, wantFiles := range map[*rotatingLogWriter]int{first: 3, second: 1} {
		files, err := os.ReadDir(filepath.Dir(writer.path))
		if err != nil || len(files) != wantFiles {
			t.Fatalf("unexpected log files: %v, %v", files, err)
		}
		assertLogMode(t, writer.path, 0o600)
		assertLogMode(t, filepath.Dir(writer.path), 0o700)
	}
	for writer, expected := range map[*rotatingLogWriter]string{first: "first profile\n", second: "second profile\n"} {
		var got string
		err := readDaemonLog(t.Context(), writer.path, 100, false, func(line string) error { got += line; return nil })
		if err != nil || got != expected {
			t.Fatalf("profile log %q: got %q, %v", writer.path, got, err)
		}
	}
}

func TestDaemonLogExternalResize(t *testing.T) {
	for _, tc := range []struct{ name, initial, replaced, want, backup string }{
		{"growth", "one", "external", "next", "external"},
		{"truncate", "external", "one", "onenext", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "agentd.log")
			w := openTestDaemonWriter(t, path, 8)
			appendDaemonLog(t, w, tc.initial)
			if err := os.WriteFile(path, []byte(tc.replaced), 0o600); err != nil {
				t.Fatal(err)
			}
			appendDaemonLog(t, w, "next")
			got, err := os.ReadFile(path)
			if err != nil || string(got) != tc.want {
				t.Fatalf("active = %q, %v; want %q", got, err, tc.want)
			}
			got, err = os.ReadFile(path + ".1")
			if tc.backup == "" && !errors.Is(err, os.ErrNotExist) || tc.backup != "" && (err != nil || string(got) != tc.backup) {
				t.Fatalf("backup = %q, %v", got, err)
			}
		})
	}
}

func TestDaemonLogReplacement(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows denies renaming the open file; in-place rotation is tested separately")
	}
	path := filepath.Join(t.TempDir(), "agentd.log")
	w := openTestDaemonWriter(t, path, 64)
	appendDaemonLog(t, w, "old\n")
	old := w.file
	if err := os.Rename(path, path+".moved"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("new\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	appendDaemonLog(t, w, "next\n")
	assertDaemonLogClosed(t, old)
	for suffix, want := range map[string]string{"": "new\nnext\n", ".moved": "old\n"} {
		got, err := os.ReadFile(path + suffix)
		if err != nil || string(got) != want {
			t.Fatalf("%s: %q, %v; want %q", suffix, got, err, want)
		}
	}

	// A replaced path must pass the same regular-file check as the first open.
	other := filepath.Join(t.TempDir(), "other-profile.log")
	if err := os.WriteFile(other, []byte("other\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(path, path+".saved"); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(other, path); err != nil {
		t.Fatal(err)
	}
	old = w.file
	if n, err := w.Write([]byte("private\n")); n != 0 || err == nil {
		t.Fatalf("accepted a symlink replacement: %d, %v", n, err)
	}
	assertDaemonLogClosed(t, old)
	if got, err := os.ReadFile(other); err != nil || string(got) != "other\n" {
		t.Fatalf("unrelated log changed: %q, %v", got, err)
	}
	if err := os.Rename(path+".saved", path); err != nil {
		t.Fatal(err)
	}
	appendDaemonLog(t, w, "restored\n")
	if got, err := os.ReadFile(path); err != nil || string(got) != "new\nnext\nrestored\n" {
		t.Fatalf("restored log: %q, %v", got, err)
	}
}

func TestDaemonLogCloseAfterFailedRotation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "agentd.log")
	w := openTestDaemonWriter(t, path, 8)
	appendDaemonLog(t, w, "original")
	old := w.file
	w.renameActive = func(string, string) error { return os.ErrPermission }
	var console bytes.Buffer
	if n, err := io.WriteString(composeDaemonLogOutput(&console, w), "retry"); n != 0 || !errors.Is(err, os.ErrPermission) {
		t.Fatalf("rotation failure = %d, %v", n, err)
	}
	if got := console.String(); got != "retry" {
		t.Fatalf("console after rotation failure = %q", got)
	}
	assertDaemonLogClosed(t, old)
	restored := w.file
	if restored == nil {
		t.Fatal("failed rotation did not restore the append handle")
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			if err := w.Close(); err != nil {
				t.Errorf("close: %v", err)
			}
		})
	}
	wg.Wait()
	assertDaemonLogClosed(t, restored)
	if n, err := w.Write([]byte("closed")); n != 0 || !errors.Is(err, os.ErrClosed) {
		t.Fatalf("write after close = %d, %v", n, err)
	}
	if got, err := os.ReadFile(path); err != nil || string(got) != "original" {
		t.Fatalf("original lost: %q, %v", got, err)
	}
}

func TestDaemonLogClosedForegroundOutput(t *testing.T) {
	path := filepath.Join(t.TempDir(), "agentd.log")
	w := openTestDaemonWriter(t, path, 64)
	r, out := io.Pipe()
	defer out.Close()
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(composeDaemonLogOutput(out, w), "offline\n"); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("console failure = %v", err)
	}
	if got, err := os.ReadFile(path); err != nil || string(got) != "offline\n" {
		t.Fatalf("log after closed console = %q, %v", got, err)
	}
}
