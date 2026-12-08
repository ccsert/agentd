package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const validHookManifest = `apiVersion: agentd/v1
kind: HookManifest
metadata:
  id: gate
spec:
  executable: /bin/gate
  args: ["literal", "$value"]
  hookPoints: [before_start_run]
  failurePolicy: fail_closed
  timeoutMs: 12
  priority: -1
`

func TestLoadHookManifests(t *testing.T) {
	path := t.TempDir()
	if manifests, err := LoadHookManifests(filepath.Join(path, "missing")); err != nil || len(manifests) != 0 {
		t.Fatalf("missing dir: %v %v", manifests, err)
	}
	for _, tt := range []struct{ name, old, new string }{
		{name: "valid"},
		{"missing ID", "id: gate", "id: ''"},
		{"empty executable", "/bin/gate", "''"},
		{"shell metacharacter", "/bin/gate", "'/bin/gate;more'"},
		{"invalid point", "before_start_run", "invalid"},
		{"invalid policy", "fail_closed", "invalid"},
		{"negative timeout", "timeoutMs: 12", "timeoutMs: -1"},
		{"malformed SHA", "priority: -1", "sha256: not-a-digest"},
		{"unknown field", "timeoutMs: 12", "timeout: 12"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			source := validHookManifest
			if tt.old != "" {
				source = strings.Replace(source, tt.old, tt.new, 1)
			}
			if err := os.WriteFile(filepath.Join(dir, "gate.yaml"), []byte(source), 0600); err != nil {
				t.Fatal(err)
			}
			items, err := LoadHookManifests(dir)
			if tt.old != "" {
				if err == nil {
					t.Fatal("accepted invalid manifest")
				}
				return
			}
			if err != nil || len(items) != 1 || items[0].Metadata.ID != "gate" || items[0].Spec.TimeoutMs != 12 {
				t.Fatalf("load: %v %v", items, err)
			}
		})
	}
}
