package archtest

import (
	"os/exec"
	"slices"
	"strings"
	"testing"
)

// TestKeyringIsolation covers indirect users such as the CLI and the example
// control plane. Each Go test binary has a separate keyring provider.
func TestKeyringIsolation(t *testing.T) {
	const (
		keyring = "github.com/zalando/go-keyring"
		helper  = modulePrefix + "internal/testkit"
		format  = `{{if and .Module (not .ForTest) (eq .Name "main")}}{{.ImportPath}} {{join .Deps " "}}{{end}}`
	)
	cmd := exec.CommandContext(t.Context(), "go", "list", "-deps", "-test", "-f", format, "./cmd/...", "./internal/...", "./examples/...")
	cmd.Dir = "../.."
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("inspect test dependencies: %v: %s", err, out)
	}
	checked := 0
	for line := range strings.Lines(string(out)) {
		fields := strings.Fields(line)
		if len(fields) < 2 || !strings.HasPrefix(fields[0], modulePrefix) {
			continue
		}
		isolated := slices.Contains(fields[1:], helper)
		if !strings.HasSuffix(fields[0], ".test") {
			if isolated {
				t.Errorf("production command %s imports the test keyring", fields[0])
			}
			continue
		}
		if slices.Contains(fields[1:], keyring) {
			checked++
			if !isolated {
				t.Errorf("%s can reach the OS keyring: call testkit.RunWithIsolatedKeyring in TestMain", fields[0])
			}
		}
	}
	if checked == 0 {
		t.Fatal("no test binary with credential storage was inspected")
	}
	t.Logf("inspected %d keyring-dependent test binaries", checked)
}
