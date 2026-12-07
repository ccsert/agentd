package config_test

import (
	"os"
	"path/filepath"
	"testing"

	"agentd.dev/agentd/internal/config"
)

func TestLoadDeclarativeRuntimeManifests(t *testing.T) {
	dir := t.TempDir()
	validYAML := `apiVersion: agentd.dev/v1
kind: RuntimeManifest
metadata:
  id: custom-acp
  displayName: Custom ACP Agent
spec:
  protocolFamily: acp
  executable: custom-agent
  args: ["acp"]
  capabilitiesOverride:
    supportsResume: true
    supportsSteer: true
    attributionTier: nested
`
	if err := os.WriteFile(filepath.Join(dir, "custom.yaml"), []byte(validYAML), 0o600); err != nil {
		t.Fatal(err)
	}

	manifests, err := config.LoadRuntimeManifests(dir)
	if err != nil {
		t.Fatalf("load valid manifest: %v", err)
	}
	if len(manifests) != 1 || manifests[0].Metadata.ID != "custom-acp" || !manifests[0].Spec.Capabilities.SupportsSteer {
		t.Fatalf("unexpected manifests: %+v", manifests)
	}

	// Shell injection metacharacters must be rejected.
	badDir := t.TempDir()
	badYAML := `metadata:
  id: evil
spec:
  protocolFamily: acp
  executable: "sh; rm -rf /"
`
	if err := os.WriteFile(filepath.Join(badDir, "bad.yaml"), []byte(badYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := config.LoadRuntimeManifests(badDir); err == nil {
		t.Fatalf("expected error for shell metacharacters in spec.executable")
	}
}
