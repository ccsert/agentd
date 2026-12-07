package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestPreOneSemverBlocksMajorOne(t *testing.T) {
	if _, err := parsePreOneSemver("1.0.0"); err == nil {
		t.Fatal("expected 1.0.0 to be rejected by pre-1.0 guard")
	}
	if _, err := parsePreOneSemver("2.1.0"); err == nil {
		t.Fatal("expected 2.1.0 to be rejected by pre-1.0 guard")
	}
	if _, err := bumpVersion(semver{Major: 0, Minor: 9, Patch: 0}, "major"); err == nil {
		t.Fatal("expected major bump to be rejected by pre-1.0 guard")
	}
	v, err := parsePreOneSemver("0.4.0")
	if err != nil {
		t.Fatalf("parse 0.4.0: %v", err)
	}
	nextMinor, err := bumpVersion(v, "minor")
	if err != nil || nextMinor.String() != "0.5.0" {
		t.Fatalf("bump minor: got %q, err %v", nextMinor, err)
	}
	nextPatch, err := bumpVersion(v, "patch")
	if err != nil || nextPatch.String() != "0.4.1" {
		t.Fatalf("bump patch: got %q, err %v", nextPatch, err)
	}
	nextDev, err := bumpVersion(v, "dev")
	if err != nil || nextDev.String() != "0.5.0-dev" {
		t.Fatalf("bump dev: got %q, err %v", nextDev, err)
	}
	released, err := bumpVersion(nextDev, "release")
	if err != nil || released.String() != "0.5.0" {
		t.Fatalf("bump release: got %q, err %v", released, err)
	}
}

func TestVersionSyncAndCheckTempRepo(t *testing.T) {
	root := t.TempDir()
	files := map[string]string{
		"VERSION":                              "0.4.0\n",
		"internal/version/version.go":          "package version\n\nvar (\n\tVersion = \"0.1.0-dev\"\n\tCommit  = \"none\"\n)\n",
		"sdk/ts/package.json":                  "{\n  \"name\": \"@agentd/sdk\",\n  \"version\": \"0.1.0\"\n}\n",
		"sdk/java/pom.xml":                     "<project>\n  <artifactId>agentd-sdk-java</artifactId>\n  <version>0.1.0-SNAPSHOT</version>\n</project>\n",
		"examples/java-direct-client/pom.xml":  "<project>\n  <artifactId>agentd-java-direct-client</artifactId>\n  <version>0.1.0-SNAPSHOT</version>\n  <dependency><artifactId>agentd-sdk-java</artifactId>\n  <version>0.1.0-SNAPSHOT</version></dependency>\n</project>\n",
	}
	for rel, content := range files {
		full := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", rel, err)
		}
		if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
			t.Fatalf("write %s: %v", rel, err)
		}
	}

	if _, err := run(root, []string{"check"}); err == nil {
		t.Fatal("expected check to fail before sync")
	}
	if _, err := run(root, []string{"sync"}); err != nil {
		t.Fatalf("sync failed: %v", err)
	}
	if _, err := run(root, []string{"check"}); err != nil {
		t.Fatalf("check failed after sync: %v", err)
	}
	if _, err := run(root, []string{"bump", "minor"}); err != nil {
		t.Fatalf("bump minor failed: %v", err)
	}
	if _, err := run(root, []string{"check"}); err != nil {
		t.Fatalf("check failed after bump: %v", err)
	}
	raw, err := os.ReadFile(filepath.Join(root, "VERSION"))
	if err != nil {
		t.Fatalf("read VERSION: %v", err)
	}
	if strings.TrimSpace(string(raw)) != "0.5.0" {
		t.Fatalf("expected 0.5.0, got %q", string(raw))
	}
	if _, err := run(root, []string{"set", "1.0.0"}); err == nil {
		t.Fatal("expected set 1.0.0 to be rejected")
	}
}
