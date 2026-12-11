package codex

import (
	"errors"
	"strings"
	"testing"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestCodexApprovalReviewerRouting(t *testing.T) {
	for _, tc := range []struct {
		scenario, native, model string
		fork                    bool
		refuse                  bool
	}{
		{scenario: "reviewer-start"},
		{scenario: "resume", native: "previous"},
		{scenario: "fork", native: "source", fork: true, model: "fork-model"},
		{scenario: "reviewer-mismatch", refuse: true},
		{scenario: "reviewer-missing", refuse: true},
	} {
		t.Run(tc.scenario, func(t *testing.T) {
			workdir := t.TempDir()
			t.Setenv("AGENTD_CODEX_TEST_CWD", workdir)
			t.Setenv("AGENTD_TEST_CODEX_REVIEWER", "user")
			s, err := fakeDriver(t, tc.scenario).OpenSession(t.Context(), spi.OpenRequest{
				ResolvedWorkdir: workdir,
				Spec:            &pb.RunSpec{ApprovalMode: "ask", NativeSessionHandle: tc.native, ForkSession: tc.fork, Model: tc.model},
			})
			if tc.refuse {
				var startup *spi.StartupError
				if s != nil || !errors.As(err, &startup) || startup.Code != pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION ||
					!strings.Contains(startup.Message, "approvalsReviewer=user") {
					t.Fatalf("unverified reviewer session=%v err=%v", s, err)
				}
				return
			}
			if err != nil || s == nil {
				t.Fatalf("verified reviewer session=%v err=%v", s, err)
			}
			closeSession(t, s)
		})
	}
}

func TestCodexVerifiesLockedMCPRegistration(t *testing.T) {
	for _, scenario := range []string{"mcp-verified", "mcp-collision", "mcp-unscoped", "mcp-other-environment", "mcp-plugin", "mcp-other-origin", "mcp-restricted"} {
		t.Run(scenario, func(t *testing.T) {
			server := &pb.McpServerSpec{
				Name: "fixture", Locked: true, Transport: "http", Endpoint: "http://127.0.0.1:1234/mcp",
			}
			if scenario == "mcp-restricted" {
				server.AllowedTools = []string{"ping"}
			}
			s := openFake(t, fakeDriver(t, scenario), &pb.RunSpec{ApprovalMode: "auto_safe",
				UserQuestionsMode: "unattended", McpServers: []*pb.McpServerSpec{server}}, nil).(*session)
			s.mu.Lock()
			scope := s.lockedMCP["fixture"]
			s.mu.Unlock()
			if (scope == threadMCPRegistration) != (scenario == "mcp-verified") {
				t.Fatalf("registration scope = %q", scope)
			}
		})
	}
}
