package claude

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

const probeFixtureEnv = "AGENTD_TEST_CLAUDE_PROBE_PID"

func TestMain(m *testing.M) {
	if pidFile := os.Getenv(probeFixtureEnv); pidFile != "" {
		os.Exit(runProbeCLI(pidFile))
	}
	os.Exit(m.Run())
}

func runProbeCLI(pidFile string) int {
	args := os.Args[1:]
	if slices.Equal(args, []string{"--version"}) {
		fmt.Println("2.0.0 fixture")
		return 0
	}
	scenario := os.Getenv("AGENTD_TEST_CLAUDE_PROBE_SCENARIO")
	if slices.Equal(args, []string{"auth", "status", "--json"}) {
		switch scenario {
		case "catalog-auth-timeout":
			if os.WriteFile(pidFile+".auth", []byte(strconv.Itoa(os.Getpid())), 0600) != nil {
				return 2
			}
			time.Sleep(30 * time.Second)
			return 2
		case "ambiguous-token":
			fmt.Println(`{"loggedIn":true,"authMethod":"oauth_token"}`)
			return 0
		case "unauthenticated":
			fmt.Println(`{"loggedIn":false,"authMethod":"none"}`)
			return 1
		}
		return 2
	}
	wantArgs := []string{"-p", "--output-format", "stream-json", "--input-format", "stream-json", "--verbose", "--permission-prompts", "none"}
	if !slices.Equal(args, wantArgs) {
		return 2
	}
	var request wireRequest
	dec := json.NewDecoder(os.Stdin)
	if dec.Decode(&request) != nil ||
		request.Type != "control_request" || request.RequestID != "probe-init" || request.Request.Subtype != "initialize" {
		return 2
	}
	if os.WriteFile(pidFile, []byte(strconv.Itoa(os.Getpid())), 0600) != nil {
		return 2
	}
	if suffix, ok := strings.CutPrefix(scenario, "catalog-"); ok {
		return runCatalogFixture(suffix, pidFile, dec)
	}
	switch scenario {
	case "exit":
		return 3
	case "timeout":
		fmt.Println("malformed input")
	case "rejected":
		fmt.Println(`{"type":"control_response","response":{"request_id":"probe-init","subtype":"error","error":"raw-secret"}}`)
	case "malformed":
		fmt.Println(`{"type":"control_response","response":{"request_id":"probe-init","subtype":"success","response":42}}`)
		return 0
	case "unauthenticated":
		fmt.Println(`{"type":"control_response","response":{"request_id":"probe-init","subtype":"success","response":{"account":{"tokenSource":"none","email":"stale@example.invalid"}}}}`)
	case "authenticated":
		fmt.Println("a malformed banner")
		fmt.Println(`{"type":"control_response","response":{"request_id":"unrelated","subtype":"success","response":{}}}`)
		fmt.Println(`{"type":"control_response","response":{"request_id":"probe-init","subtype":"success","response":{"account":{"tokenSource":"oauth","apiProvider":"firstParty","email":"user@example.invalid","token":"raw-secret"},"models":[]}}}`)
	case "api-key":
		fmt.Println(`{"type":"control_response","response":{"request_id":"probe-init","subtype":"success","response":{"account":{"tokenSource":"none","apiKeySource":"ANTHROPIC_API_KEY"}}}}`)
	case "auth-token":
		fmt.Println(`{"type":"control_response","response":{"request_id":"probe-init","subtype":"success","response":{"account":{"tokenSource":"ANTHROPIC_AUTH_TOKEN"}}}}`)
	case "ambiguous-token", "auth-status-failed":
		fmt.Println(`{"type":"control_response","response":{"request_id":"probe-init","subtype":"success","response":{"account":{"tokenSource":"none"}}}}`)
	case "models", "mismatched-context":
		fmt.Println(`{"type":"control_response","response":{"request_id":"probe-init","subtype":"success","response":{"account":{"tokenSource":"oauth","apiProvider":"firstParty","token":"raw-secret"},"models":[{"value":"default","resolvedModel":"sonnet-latest","displayName":"Default","inputTokenLimit":64000},{"value":"sonnet","resolvedModel":"sonnet-latest","displayName":"Sonnet","supportedEffortLevels":["low","high","high"]},{"value":"sonnet","supportedEffortLevels":["high","max"]},{"resolvedModel":"haiku","displayName":"Haiku"},{"displayName":"Missing ID"}]}}}`)
	default:
		return 2
	}
	if (scenario == "models" || scenario == "mismatched-context") && dec.Decode(&request) == nil {
		if request.Request.Subtype != "get_settings" {
			return 2
		}
		fmt.Printf(`{"type":"control_response","response":{"request_id":%q,"subtype":"success","response":{"applied":{"model":"haiku"}}}}`+"\n", request.RequestID)
		if dec.Decode(&request) != nil || request.Request.Subtype != "get_context_usage" {
			return 2
		}
		contextModel := "haiku"
		if scenario == "mismatched-context" {
			contextModel = "sonnet-latest"
		}
		fmt.Printf(`{"type":"control_response","response":{"request_id":%q,"subtype":"success","response":{"model":%q,"maxTokens":100000,"rawMaxTokens":200000,"totalTokens":14205}}}`+"\n", request.RequestID, contextModel)
	}
	// Hold the process open so these tests verify the probe actually stops it.
	time.Sleep(30 * time.Second)
	return 0
}

func TestProbeLevels(t *testing.T) {
	for _, tc := range []struct {
		name, scenario, label string
		level                 pb.ProbeLevel
		authenticated         bool
		models                int
	}{
		{name: "unspecified", level: pb.ProbeLevel_PROBE_LEVEL_UNSPECIFIED},
		{name: "local", level: pb.ProbeLevel_PROBE_LEVEL_LOCAL},
		{name: "authenticated", scenario: "authenticated", level: pb.ProbeLevel_PROBE_LEVEL_ACCOUNT, authenticated: true, label: "user@example.invalid"},
		{name: "account_omits_models", scenario: "models", level: pb.ProbeLevel_PROBE_LEVEL_ACCOUNT, authenticated: true, label: "firstParty"},
		{name: "unauthenticated", scenario: "unauthenticated", level: pb.ProbeLevel_PROBE_LEVEL_ACCOUNT},
		{name: "api-key", scenario: "api-key", level: pb.ProbeLevel_PROBE_LEVEL_ACCOUNT, authenticated: true, label: "ANTHROPIC_API_KEY"},
		{name: "auth-token", scenario: "auth-token", level: pb.ProbeLevel_PROBE_LEVEL_ACCOUNT, authenticated: true, label: "ANTHROPIC_AUTH_TOKEN"},
		{name: "ambiguous-token", scenario: "ambiguous-token", level: pb.ProbeLevel_PROBE_LEVEL_ACCOUNT, authenticated: true, label: "Claude Code"},
		{name: "auth-status-failed", scenario: "auth-status-failed", level: pb.ProbeLevel_PROBE_LEVEL_ACCOUNT},
		{name: "models", scenario: "models", level: pb.ProbeLevel_PROBE_LEVEL_MODELS, authenticated: true, label: "firstParty", models: 3},
		{name: "mismatched-context", scenario: "mismatched-context", level: pb.ProbeLevel_PROBE_LEVEL_MODELS, authenticated: true, label: "firstParty", models: 3},
		{name: "exit", scenario: "exit", level: pb.ProbeLevel_PROBE_LEVEL_MODELS},
		{name: "rejected", scenario: "rejected", level: pb.ProbeLevel_PROBE_LEVEL_ACCOUNT},
		{name: "malformed", scenario: "malformed", level: pb.ProbeLevel_PROBE_LEVEL_MODELS},
		{name: "timeout", scenario: "timeout", level: pb.ProbeLevel_PROBE_LEVEL_MODELS},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			pidFile := filepath.Join(dir, "probe.pid")
			t.Setenv("HOME", dir)
			t.Setenv("USERPROFILE", dir)
			t.Setenv(probeFixtureEnv, pidFile)
			t.Setenv("AGENTD_TEST_CLAUDE_PROBE_SCENARIO", tc.scenario)
			t.Setenv("GORACE", "atexit_sleep_ms=0")
			executable, err := os.Executable()
			if err != nil {
				t.Fatal(err)
			}

			ctx := t.Context()
			if tc.scenario == "timeout" {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, time.Second)
				defer cancel()
			}
			start := time.Now()
			desc, err := New(executable).Probe(ctx, tc.level)
			if err != nil || !desc.GetInstalled() || desc.GetVersion() != "2.0.0 fixture" ||
				desc.GetAuthenticated() != tc.authenticated || desc.GetAccountLabel() != tc.label || len(desc.GetModels()) != tc.models {
				t.Fatalf("unexpected descriptor %v, err %v", desc, err)
			}
			want := pb.RuntimeAuthState_RUNTIME_AUTH_STATE_NOT_PROBED
			switch tc.scenario {
			case "authenticated", "models", "mismatched-context", "api-key", "auth-token", "ambiguous-token":
				want = pb.RuntimeAuthState_RUNTIME_AUTH_STATE_AUTHENTICATED
			case "unauthenticated":
				want = pb.RuntimeAuthState_RUNTIME_AUTH_STATE_UNAUTHENTICATED
			case "exit", "rejected", "malformed", "timeout", "auth-status-failed":
				want = pb.RuntimeAuthState_RUNTIME_AUTH_STATE_PROBE_FAILED
			}
			if desc.GetAuthState() != want || !desc.GetProbedAt().IsValid() ||
				(desc.GetProbeError() != "") != (want == pb.RuntimeAuthState_RUNTIME_AUTH_STATE_PROBE_FAILED) ||
				strings.Contains(desc.GetProbeError(), "raw-secret") {
				t.Fatalf("unexpected readiness %v", desc)
			}
			wantState := pb.ModelCatalogState_MODEL_CATALOG_STATE_NOT_PROBED
			var wantIssue pb.ModelCatalogIssue
			if tc.level == pb.ProbeLevel_PROBE_LEVEL_MODELS {
				switch tc.scenario {
				case "models", "mismatched-context":
					wantState, wantIssue = pb.ModelCatalogState_MODEL_CATALOG_STATE_PARTIAL, pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_INVALID_RESPONSE
				case "timeout":
					wantState, wantIssue = pb.ModelCatalogState_MODEL_CATALOG_STATE_FAILED, pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_TIMEOUT
					if ctx.Err() != nil {
						t.Fatalf("probe exhausted caller cleanup budget: elapsed %v", time.Since(start))
					}
				default:
					wantState, wantIssue = pb.ModelCatalogState_MODEL_CATALOG_STATE_FAILED, pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_HANDSHAKE_FAILED
				}
			}
			if desc.GetModelCatalogState() != wantState || desc.GetModelCatalogIssue() != wantIssue {
				t.Fatalf("unexpected model catalog: %v", desc)
			}
			if tc.models == 3 {
				defaultModel, sonnet, haiku := desc.Models[0], desc.Models[1], desc.Models[2]
				var window int64
				if tc.scenario == "models" {
					window = 100000
				}
				if sonnet.Id != "sonnet" || sonnet.DisplayName != "Sonnet" ||
					!slices.Equal(sonnet.ReasoningEfforts, []string{"low", "high", "max"}) ||
					haiku.Id != "haiku" || haiku.DisplayName != "Haiku" ||
					defaultModel.GetContextWindow() != 64000 || haiku.GetContextWindow() != window || defaultModel.GetIsDefault() || sonnet.GetIsDefault() || !haiku.GetIsDefault() || desc.GetDefaultModel() != "haiku" {
					t.Fatalf("unexpected models %v", desc.Models)
				}
			}
			if tc.scenario == "" {
				if _, err := os.Stat(pidFile); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("local probe started a stream-json handshake: %v", err)
				}
				return
			}
			assertProbeReaped(t, pidFile)
		})
	}
}

func assertProbeReaped(t *testing.T, pidFile string) {
	t.Helper()
	data, err := os.ReadFile(pidFile)
	if err != nil {
		t.Fatal(err)
	}
	pid, err := strconv.Atoi(string(data))
	if err != nil || pid <= 0 {
		t.Fatalf("invalid fixture PID %q: %v", data, err)
	}
	process, err := os.FindProcess(pid)
	if err != nil {
		// OpenProcess returns ERROR_INVALID_PARAMETER (87) after a PID is reaped.
		if runtime.GOOS == "windows" && errors.Is(err, syscall.Errno(87)) {
			return
		}
		t.Fatal(err)
	}
	defer process.Release()
	if runtime.GOOS == "windows" {
		t.Fatalf("probe process %d was not reaped", pid)
	}
	err = process.Signal(syscall.Signal(0))
	if !errors.Is(err, os.ErrProcessDone) {
		t.Fatalf("probe process %d was not reaped: %v", pid, err)
	}
}
