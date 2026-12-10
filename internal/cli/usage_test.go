package cli

import (
	"bytes"
	"path/filepath"
	"strings"
	"testing"
)

func TestUsageOnlyForCommandSyntaxErrors(t *testing.T) {
	missingConfig := filepath.Join(t.TempDir(), "missing.yaml")
	for _, tc := range []struct {
		name      string
		args      []string
		wantError string
		wantUsage bool
	}{
		{"bad flag", []string{"daemon", "run", "--bad-flag"}, "unknown flag", true},
		{"bad flag on previously silenced command", []string{"watch", "--bad-flag"}, "unknown flag", true},
		{"bad arguments", []string{"watch", "one", "two"}, "accepts at most", true},
		{"required flag", []string{"storage", "export", "sample"}, "required flag", true},
		{"exclusive flags", []string{"cancel", "sample", "--force", "--complete-if-idle"}, "none of the others can be", true},
		{"daemon startup", []string{"daemon", "run", "--listen", "auto", "--config", missingConfig}, "missing.yaml", false},
		{"invalid endpoint", []string{"status", "--addr", "invalid://address"}, "daemon endpoint", false},
		{"offline runtime", []string{"secret", "list", "--config", missingConfig}, "missing.yaml", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("HOME", t.TempDir())
			var output bytes.Buffer
			cmd := NewRootCmd()
			cmd.SetArgs(tc.args)
			cmd.SetOut(&output)
			cmd.SetErr(&output)
			err := cmd.Execute()
			got := output.String()
			if err == nil || !strings.Contains(err.Error(), tc.wantError) {
				t.Fatalf("error = %v, output = %q", err, got)
			}
			if strings.Contains(got, "Usage:") != tc.wantUsage || strings.Count(got, "Error:") != 1 {
				t.Fatalf("unexpected output: %q", got)
			}
		})
	}
}
