package pluginmgr

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestInspectAllIsOfflineAndValidatesAllowlist(t *testing.T) {
	cfg := testConfig(t)
	// Deliberately not executable content. Inspection only hashes the file.
	path := writeFixture(t, filepath.Join(cfg.PluginsDir, testPlugin), "offline contents", 0o644)
	digest, err := hashBinary(path)
	if err != nil {
		t.Fatal(err)
	}
	const mismatch = "agentd-workspace-wrong"
	const empty = "agentd-hook-empty"
	const unlisted = "agentd-hook-unlisted"
	const missing = "agentd-driver-missing"
	for _, name := range []string{mismatch, empty, unlisted} {
		writeFixture(t, filepath.Join(cfg.PluginsDir, name), name, 0o644)
	}
	cfg.PluginAllowlist = map[string]string{testPlugin: strings.ToUpper(digest), mismatch: digest, empty: "", missing: digest}
	writeFixture(t, filepath.Join(cfg.HooksDir, "sample.yaml"), `apiVersion: agentd.dev/v1
kind: HookManifest
metadata:
  id: sample-hook
spec:
  executable: missing-test-hook
  hookPoints: [BEFORE_START_RUN]
`, 0o644)
	writeFixture(t, filepath.Join(cfg.RuntimesDir, "sample.yaml"), `apiVersion: agentd.dev/v1
kind: RuntimeManifest
metadata:
  id: sample-acp
  displayName: Test runtime
spec:
  protocolFamily: acp
  executable: missing-test-runtime
`, 0o644)

	all, readErr, verifyErr := InspectAll(cfg)
	if readErr != nil || verifyErr == nil {
		t.Fatalf("unexpected inspection results: %v, %v", readErr, verifyErr)
	}
	byName := make(map[string]*pb.PluginRuntimeStatus)
	for _, view := range all {
		byName[view.Status.Name] = view.Status
	}
	for name, want := range map[string]string{testPlugin: "allowed", mismatch: "mismatch", empty: "empty-hash", unlisted: "unlisted", missing: "mismatch"} {
		if got := byName[name].GetAllowlistStatus(); got != want {
			t.Errorf("allowlist %q = %q, want %q", name, got, want)
		}
	}
	if byName["sample-hook"].GetKind() != pb.PluginKind_PLUGIN_KIND_HOOK_MANIFEST ||
		byName["sample-acp"].GetKind() != pb.PluginKind_PLUGIN_KIND_ACP_MANIFEST {
		t.Fatal("missing declarative manifests")
	}
	if !byName[testPlugin].GetEnabled() || byName[unlisted].GetState() != pb.PluginLifecycleState_PLUGIN_LIFECYCLE_STATE_UNLISTED {
		t.Fatal("incorrect enabled or unlisted status")
	}
	one, readErr, verifyErr := InspectOne(cfg, testPlugin)
	if readErr != nil || verifyErr != nil || one.Status.GetSha256() != digest {
		t.Fatalf("inspect one: %v, %v", readErr, verifyErr)
	}
	if _, err, verifyErr := InspectOne(cfg, "unknown"); !errors.Is(err, ErrPluginNotFound) || verifyErr != nil {
		t.Fatalf("unknown inspection: %v, %v", err, verifyErr)
	}
	for _, path := range []string{statePath(cfg), registryPath(cfg)} {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatalf("read-only inspection modified disk: %v", err)
		}
	}
}

func TestPluginNamesRejectUnsafeSlugs(t *testing.T) {
	for _, name := range []string{
		"agentd-driver-", "agentd-driver-..", "agentd-driver-a/b", "agentd-driver-a\\b",
		"agentd-workspace-a b", "agentd-hook-a;rm", "agentd-hook-a.exe:stream",
	} {
		if PluginKindFromName(name) != pb.PluginKind_PLUGIN_KIND_UNSPECIFIED {
			t.Errorf("accepted unsafe plugin name %q", name)
		}
	}
}
