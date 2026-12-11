package acp

import (
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

const (
	geminiFirst       = "0aee0033-145f-4a89-92fe-111166cda524"
	geminiSecond      = "ddf45c6d-3532-4bd3-9f03-09b3635c3e36"
	geminiListFixture = "Available sessions for this project (2):\n" +
		"  7. Fix (one) (2 hours ago) [" + geminiFirst + "]\n" +
		"  19. Follow-up (Just now, current) [" + geminiSecond + "]\n"
)

func runGeminiListFixture() int {
	cwd, err := os.Getwd()
	if err != nil || canonicalSessionDir(cwd) != canonicalSessionDir(os.Getenv("AGENTD_TEST_ACP_SESSION_CWD")) ||
		len(os.Args) != 4 || !slices.Equal(os.Args[1:3], []string{"--list-sessions", "--fake-responses"}) ||
		os.Getenv("GEMINI_API_KEY") != "agentd-session-list" {
		return 2
	}
	raw, err := os.ReadFile(os.Args[3])
	if err != nil || len(raw) != 0 {
		return 2
	}
	fmt.Print(geminiListFixture)
	return 0
}

func TestGeminiNativeSessionListFallback(t *testing.T) {
	for _, scenario := range []string{"gemini-list", "gemini-list-method-missing"} {
		t.Run(scenario, func(t *testing.T) {
			d := fakeDriver(t, scenario, false)
			d.spec.ID, d.spec.Source = "gemini", "builtin"
			d.spec.VersionArgs = []string{"-test.run=^$"}
			t.Setenv("AGENTD_TEST_GEMINI_LIST", "1")
			t.Setenv("GORACE", "atexit_sleep_ms=0")
			cwd := t.TempDir()
			t.Setenv("AGENTD_TEST_ACP_SESSION_CWD", canonicalSessionDir(cwd))
			desc, err := d.Probe(t.Context(), pb.ProbeLevel_PROBE_LEVEL_ACCOUNT)
			if err != nil || !desc.GetCapabilities().GetSupportsSessionList() || !desc.GetCapabilities().GetSupportsResume() {
				t.Fatalf("Gemini probe = %v, %v", desc, err)
			}
			first, cursor, err := d.ListSessions(t.Context(), cwd, 1, "")
			if err != nil || len(first) != 1 || first[0].GetNativeSessionHandle() != geminiFirst ||
				first[0].GetTitle() != "Fix (one)" || first[0].GetWorkdir() != canonicalSessionDir(cwd) || cursor == "" {
				t.Fatalf("first page = %v, %q, %v", first, cursor, err)
			}
			second, cursor, err := d.ListSessions(t.Context(), cwd, 1, cursor)
			if err != nil || len(second) != 1 || second[0].GetNativeSessionHandle() != geminiSecond ||
				second[0].GetTitle() != "Follow-up" || cursor != "" {
				t.Fatalf("second page = %v, %q, %v", second, cursor, err)
			}
		})
	}
}

func TestGeminiSessionListTimestampsAndInvalidRows(t *testing.T) {
	now := time.Date(2026, 12, 11, 12, 34, 56, 0, time.UTC)
	out := strings.Replace(geminiListFixture, "Fix (one)", "\x1b[36mFix (one)\x1b[0m", 1) +
		"  3. invalid (Just now) [deadbeef]\n" +
		"  4. repeated (Just now) [" + geminiFirst + "]\n"
	sessions, next, err := parseGeminiSessions([]byte(out), "gemini", "/work", now, 0, "")
	if err != nil || next != "" || len(sessions) != 2 || sessions[0].GetTitle() != "Fix (one)" ||
		!sessions[0].GetUpdatedAt().AsTime().Equal(now.Add(-2*time.Hour).Truncate(time.Hour)) ||
		!sessions[1].GetUpdatedAt().AsTime().Equal(now.Truncate(time.Minute)) {
		t.Fatalf("parsed %v, %q, %v", sessions, next, err)
	}
	if sessions, _, err := parseGeminiSessions([]byte("No previous sessions found for this project."), "gemini", "/work", now, 0, ""); len(sessions) != 0 || err != nil {
		t.Fatalf("empty project returned %v, %v", sessions, err)
	}
	for _, out := range []string{"unknown response", "Available sessions for this project (1):\n  1. only short id (Just now) [deadbeef]"} {
		if _, _, err := parseGeminiSessions([]byte(out), "gemini", "/work", now, 0, ""); err == nil {
			t.Fatalf("accepted invalid output %q", out)
		}
	}
	if _, _, err := parseGeminiSessions([]byte(geminiListFixture), "gemini", "/work", now, 0, "missing-id"); err == nil {
		t.Fatal("accepted stale Gemini cursor")
	}
}
