package runtimes_test

import (
	"errors"
	"path/filepath"
	"slices"
	"testing"

	"agentd.dev/agentd/internal/runtimes/acp"
	"agentd.dev/agentd/internal/runtimes/claude"
	"agentd.dev/agentd/internal/runtimes/codex"
	"agentd.dev/agentd/internal/runtimes/cursor"
	"agentd.dev/agentd/internal/runtimes/pi"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestBuiltinApprovalCapabilityContract(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "missing-executable")
	for _, tc := range []struct {
		driver    spi.RuntimeDriver
		callbacks bool
		allowed   bool
		config    bool
	}{
		{codex.New(missing), true, true, false},
		{claude.New(missing), true, false, true},
		{acp.New(acp.Spec{ID: "fixture", Executable: missing}), true, false, false},
		{pi.New(missing), false, false, false},
		{cursor.NewWithExecutable("fixture-cursor", missing), false, false, false},
	} {
		t.Run(tc.driver.ID(), func(t *testing.T) {
			desc, err := tc.driver.Probe(t.Context(), pb.ProbeLevel_PROBE_LEVEL_LOCAL)
			if err != nil {
				t.Fatal(err)
			}
			caps := desc.GetCapabilities()
			modes := []string{"auto"}
			if tc.callbacks {
				modes = append(modes, "ask", "unattended", "auto_safe")
			}
			if !slices.Equal(caps.GetSupportedApprovalModes(), modes) || caps.GetSupportsMcpAllowedTools() != tc.allowed ||
				caps.GetSupportsUserConfigExclude() != tc.config {
				t.Fatalf("unexpected capability declaration: %v", caps)
			}
			if tc.callbacks {
				return // Each driver has protocol-level approval tests.
			}
			for _, mode := range []string{"ask", "unattended", "auto_safe"} {
				session, err := tc.driver.OpenSession(t.Context(), spi.OpenRequest{Spec: &pb.RunSpec{ApprovalMode: mode}})
				var startup *spi.StartupError
				if session != nil || !errors.As(err, &startup) || startup.Code != pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION {
					t.Fatalf("%s was not rejected before spawning: %v, %v", mode, session, err)
				}
			}
		})
	}
}

func TestEffectiveUserQuestionsMode(t *testing.T) {
	for _, tc := range []struct{ approval, questions, want string }{
		{"", "", ""},
		{"ask", "", "host"},
		{"ask", "unattended", "unattended"},
		{"auto_safe", "", "host"},
		{"auto_safe", "host", "host"},
		{"auto_safe", "unattended", "unattended"},
		{"auto", "host", "host"},
		{"unattended", "host", "unattended"},
	} {
		spec := &pb.RunSpec{ApprovalMode: tc.approval, UserQuestionsMode: tc.questions}
		if got := spi.EffectiveUserQuestionsMode(spec); got != tc.want {
			t.Errorf("approval=%q questions=%q: got %q, want %q", tc.approval, tc.questions, got, tc.want)
		}
	}
}
