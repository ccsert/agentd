package pi

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestPiAuthProbeResponse(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("PI_CODING_AGENT_DIR", dir)
	writeFixture(t, filepath.Join(dir, "settings.json"), `{"defaultProvider":"local"}`)
	for _, tc := range []struct {
		scenario string
		want     pb.RuntimeAuthState
	}{
		{"probe", pb.RuntimeAuthState_RUNTIME_AUTH_STATE_AUTHENTICATED},
		{"unauthenticated", pb.RuntimeAuthState_RUNTIME_AUTH_STATE_UNAUTHENTICATED},
		{"auth-missing-provider", pb.RuntimeAuthState_RUNTIME_AUTH_STATE_UNKNOWN},
		{"auth-unknown", pb.RuntimeAuthState_RUNTIME_AUTH_STATE_UNKNOWN},
		{"auth-invalid", pb.RuntimeAuthState_RUNTIME_AUTH_STATE_PROBE_FAILED},
		{"auth-bad-exit", pb.RuntimeAuthState_RUNTIME_AUTH_STATE_PROBE_FAILED},
		{"auth-bad-json", pb.RuntimeAuthState_RUNTIME_AUTH_STATE_PROBE_FAILED},
		{"auth-other-provider", pb.RuntimeAuthState_RUNTIME_AUTH_STATE_PROBE_FAILED},
	} {
		t.Run(tc.scenario, func(t *testing.T) {
			desc, err := fakeDriver(t, tc.scenario).Probe(t.Context(), pb.ProbeLevel_PROBE_LEVEL_ACCOUNT)
			if err != nil || desc.GetAuthState() != tc.want || desc.GetAccountLabel() != "" ||
				desc.GetAuthenticated() != (tc.want == pb.RuntimeAuthState_RUNTIME_AUTH_STATE_AUTHENTICATED) {
				t.Fatalf("auth probe = %v, %v", desc, err)
			}
		})
	}
}

func fakeAuthCheck(t *testing.T, scenario string, args []string) {
	t.Helper()
	dir, err := piAgentDir()
	if err != nil || !slices.Equal(args, []string{"--agent-dir", dir, "auth", "check", "--provider", "local", "--json", "--no-refresh"}) ||
		os.Getenv("PI_OFFLINE") != "1" {
		t.Fatalf("unexpected Pi auth invocation %v", args)
	}
	status, reason, provider, code := "ready", "", "local", 0
	switch scenario {
	case "unauthenticated":
		status, reason, code = "not_ready", "credentials_not_configured", 1
	case "auth-missing-provider":
		status, reason, code = "not_ready", "provider_not_found", 1
	case "auth-unknown":
		status, reason, code = "not_ready", "future_nonconclusive_reason", 1
	case "auth-invalid":
		status, reason, code = "invalid", "invalid_state", 2
	case "auth-bad-exit":
		code = 17
	case "auth-bad-json":
		fmt.Println("invalid data")
		os.Exit(2)
	case "auth-other-provider":
		provider = "other"
	}
	fmt.Printf("{\"status\":%q,\"reason\":%q,\"provider\":%q}\n", status, reason, provider)
	os.Exit(code)
}
