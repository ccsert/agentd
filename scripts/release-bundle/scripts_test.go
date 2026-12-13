package main

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func scriptFile(t *testing.T, dir, name string, content []byte, mode os.FileMode) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), content, mode); err != nil {
		t.Fatal(err)
	}
}

func releaseScript(t *testing.T, dir, script string, env []string, wantErr string, args ...string) {
	t.Helper()
	path, err := filepath.Abs("../" + script)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("bash", append([]string{path}, args...)...)
	cmd.Dir = dir
	cmd.Env = append([]string{"PATH=" + os.Getenv("PATH"), "LC_ALL=C"}, env...)
	out, err := cmd.CombinedOutput()
	if wantErr == "" && err != nil || wantErr != "" && (err == nil || !bytes.Contains(out, []byte(wantErr))) {
		t.Fatalf("%s: expected failure text %q, got %v: %s", script, wantErr, err, out)
	}
}

func TestReleaseArchiveComparison(t *testing.T) {
	const name = "agentd_0.20.0-dev_linux_arm64.tar.gz"
	const doc = name + ".sbom.json"
	archive, spdx := []byte("fixture archive"), []byte("fixture SPDX")
	approved, rebuilt := t.TempDir(), t.TempDir()
	manifest := []byte(fmt.Sprintf("%x  %s\n%x  %s\n", sha256.Sum256(archive), name, sha256.Sum256(spdx), doc))
	for file, content := range map[string][]byte{name: archive, doc: spdx, "checksums.txt": manifest} {
		scriptFile(t, approved, file, content, 0600)
	}
	scriptFile(t, rebuilt, name, archive, 0600)
	phase := "AGENTD_RELEASE_PHASE=verify"
	dir := "AGENTD_VERIFIED_DIR=" + approved
	hash := fmt.Sprintf("AGENTD_MANIFEST_SHA256=%x", sha256.Sum256(manifest))
	run := func(want string, env ...string) {
		t.Helper()
		releaseScript(t, rebuilt, "release-sbom.sh", env, want, name, doc)
	}
	run("missing release phase")
	run("missing independent", phase)
	run("missing candidate manifest", phase, dir)
	run("manifest changed", phase, dir, "AGENTD_MANIFEST_SHA256="+strings.Repeat("0", 64))
	run("unexpected candidate inputs", "AGENTD_RELEASE_PHASE=candidate", dir, hash)
	scriptFile(t, rebuilt, name, []byte("fixture archivE"), 0600)
	run("rebuilt archive differs", phase, dir, hash)
	scriptFile(t, rebuilt, name, archive, 0600)
	scriptFile(t, approved, doc, []byte("different SPDX"), 0600)
	run("checksum mismatch", phase, dir, hash)
	if _, err := os.Stat(filepath.Join(rebuilt, doc)); !os.IsNotExist(err) {
		t.Fatal("unverified SPDX released")
	}
	scriptFile(t, approved, doc, spdx, 0600)
	run("", phase, dir, hash)
	if got, err := os.ReadFile(filepath.Join(rebuilt, doc)); err != nil || !bytes.Equal(got, spdx) {
		t.Fatalf("SPDX not preserved: %v", err)
	}
}

func TestRequiredTestsRejectEmptyAndSkippedRuns(t *testing.T) {
	dir := t.TempDir()
	// Use a fixture test runner so this gate can itself run under go test.
	scriptFile(t, dir, "go", []byte("#!/bin/sh\nprintf '%s\\n' \"$TEST_OUTPUT\"\nexit \"$TEST_EXIT\"\n"), 0700)
	for _, tc := range []struct{ output, status, reason string }{
		{"ok", "0", "Missing or skipped required test: TestA"},
		{"--- PASS: TestA (0.3s)\n--- SKIP: TestB (0.0s)", "0", "Missing or skipped required test: TestB"},
		{"--- PASS: TestA (0.3s)\n--- PASS: TestBad (0.1s)", "0", "Missing or skipped required test: TestB"},
		{"--- PASS: TestA (0.3s)\n--- PASS: TestB (0.3s)\nFAIL", "1", "FAIL"},
		{"--- PASS: TestA (0.3s)\n--- PASS: TestB (0.3s)", "0", ""},
	} {
		releaseScript(t, dir, "run-required-tests.sh", []string{"PATH=" + dir + ":" + os.Getenv("PATH"), "TEST_OUTPUT=" + tc.output, "TEST_EXIT=" + tc.status}, tc.reason, "TestA|TestB", "./example")
	}
}
