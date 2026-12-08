package cli

import (
	"os"
	"path/filepath"
	"testing"
)

func TestInstallConfigPath(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	if got, err := installConfigPath("default", ""); err != nil || got != "" {
		t.Fatalf("default path: %q, %v", got, err)
	}
	const path = "custom config.yaml"
	if err := os.WriteFile(path, []byte("local_auth: true\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if got, err := installConfigPath("default", path); err != nil || got != filepath.Join(dir, path) {
		t.Fatalf("resolved path: %q, %v", got, err)
	}
	if err := os.WriteFile("invalid.yaml", []byte("local_auth: ["), 0600); err != nil {
		t.Fatal(err)
	}
	for _, invalid := range []string{"missing.yaml", "invalid.yaml", "."} {
		if _, err := installConfigPath("default", invalid); err == nil {
			t.Errorf("accepted invalid config path %q", invalid)
		}
	}
}
