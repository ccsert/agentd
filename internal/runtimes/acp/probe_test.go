package acp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/filelock"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

const probeFixtureEnv = "AGENTD_TEST_ACP_PROBE_PID"

func TestManifestEnvironmentAndResumeOverride(t *testing.T) {
	base := t.TempDir()
	t.Setenv(fakeAgentEnv, "env-filter")
	t.Setenv("AGENTD_TEST_ALLOW", "explicit")
	t.Setenv("AGENTD_TEST_DENY", "inherited-secret")
	t.Setenv("AGENTD_TEST_PATH", os.Getenv("PATH"))
	t.Setenv("LC_AGENTD_TEST", "locale")
	t.Setenv("XDG_AGENTD_TEST", "xdg")
	t.Setenv("OPENAI_API_KEY", "inherited-key")
	t.Setenv(spi.ScopedRunTokenEnv, "inherited-token")
	for _, resume := range []bool{true, false} {
		t.Run(strconv.FormatBool(resume), func(t *testing.T) {
			dir := t.TempDir()
			executable, err := os.Executable()
			if err != nil {
				t.Fatal(err)
			}
			yaml := fmt.Sprintf(`apiVersion: agentd.dev/v1
kind: RuntimeManifest
metadata:
  id: test-acp
spec:
  protocolFamily: acp
  executable: %q
  args: ["-test.run=^TestACPFakeAgent$"]
  versionArgs: ["-test.run=^$"]
  envAllowlist: [AGENTD_TEST_ACP_FAKE, AGENTD_TEST_ALLOW, AGENTD_TEST_PATH, GORACE]
  capabilitiesOverride:
    supportsResume: %t
`, filepath.ToSlash(executable), resume)
			if err := os.WriteFile(filepath.Join(dir, "test.yaml"), []byte(yaml), 0o600); err != nil {
				t.Fatal(err)
			}
			manifests, err := config.LoadRuntimeManifests(dir)
			if err != nil || len(manifests) != 1 {
				t.Fatalf("load manifest = %v, %v", manifests, err)
			}
			d := New(SpecFromManifest(manifests[0]))
			for _, level := range []pb.ProbeLevel{pb.ProbeLevel_PROBE_LEVEL_LOCAL, pb.ProbeLevel_PROBE_LEVEL_ACCOUNT} {
				desc, err := d.Probe(t.Context(), level)
				if err != nil || !desc.GetInstalled() || desc.GetCapabilities().GetSupportsResume() != resume {
					t.Fatalf("manifest probe (%s) = %v, %v", level, desc, err)
				}
			}
			spec := &pb.RunSpec{
				Workspace:       &pb.WorkspaceSpec{EnvVars: map[string]string{"AGENTD_TEST_WORKSPACE": "workspace"}},
				ModelProvider:   &pb.ModelProviderConfig{BaseUrl: "http://localhost:3425/v1", ApiKey: "provider-key"},
				AgentVisibility: pb.AgentVisibility_AGENT_VISIBILITY_SIBLINGS_READONLY,
				RunCredentials:  map[string]string{spi.ScopedRunTokenEnv: "scoped-token"},
			}
			s, err := d.OpenSession(t.Context(), spi.OpenRequest{Spec: spec, ResolvedWorkdir: base})
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close(t.Context(), true)
			if s.EffectiveCapabilities().GetSupportsResume() {
				t.Fatal("a live ACP session needs peer support for resume")
			}
		})
	}
}

func TestMain(m *testing.M) {
	if os.Getenv("AGENTD_TEST_GEMINI_LIST") != "" && slices.Contains(os.Args, "--list-sessions") {
		os.Exit(runGeminiListFixture())
	}
	if pidFile := os.Getenv(probeFixtureEnv); pidFile != "" {
		os.Exit(runProbeAgent(pidFile))
	}
	os.Exit(m.Run())
}

func runProbeAgent(pidFile string) int {
	switch {
	case slices.Equal(os.Args[1:], []string{"--hold-probe-output"}):
		release, err := filelock.Acquire(pidFile + ".lock")
		if err != nil {
			return 2
		}
		defer release()
		if os.WriteFile(pidFile+".ready", nil, 0600) != nil {
			return 2
		}
		time.Sleep(10 * time.Second)
		return 0
	case slices.Equal(os.Args[1:], []string{"--probe-version"}):
		fmt.Println("1.2.3 fixture")
		return 0
	case !slices.Equal(os.Args[1:], []string{"--probe-stdio"}):
		if mode := os.Getenv("AGENTD_TEST_NATIVE_CATALOG"); mode != "" {
			return runNativeCatalogFixture(mode, pidFile+".native")
		}
		return 2
	}
	var request struct {
		JSONRPC string `json:"jsonrpc"`
		ID      int
		Method  string
		Params  struct {
			ProtocolVersion    int
			ClientCapabilities map[string]json.RawMessage
			ClientInfo         struct{ Name, Version string }
		}
	}
	if json.NewDecoder(os.Stdin).Decode(&request) != nil ||
		request.JSONRPC != "2.0" || request.ID != 1 || request.Method != "initialize" ||
		request.Params.ProtocolVersion != 1 || request.Params.ClientCapabilities == nil || len(request.Params.ClientCapabilities) != 0 ||
		request.Params.ClientInfo.Name != "agentd" || request.Params.ClientInfo.Version != "probe" {
		return 2
	}
	if os.WriteFile(pidFile, []byte(strconv.Itoa(os.Getpid())), 0600) != nil {
		return 2
	}
	switch scenario := os.Getenv("AGENTD_TEST_ACP_PROBE_SCENARIO"); scenario {
	case "orphan-output", "orphan-response":
		// A launcher exits during initialize, but a worker inherits its
		// stdout. The worker belongs to the launcher's process group.
		worker := exec.Command(os.Args[0], "--hold-probe-output")
		worker.Stdout = os.Stdout
		if worker.Start() != nil {
			return 2
		}
		defer worker.Process.Release()
		for until := time.Now().Add(3 * time.Second); time.Now().Before(until); {
			if _, err := os.Stat(pidFile + ".ready"); err == nil {
				if scenario == "orphan-response" {
					fmt.Println(`{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"authenticated":true}}`)
					return 0
				}
				return 3
			}
			time.Sleep(5 * time.Millisecond)
		}
		return 2
	case "finish-index":
		if os.Getenv("GEMINI_CLI_NO_RELAUNCH") != "1" {
			return 2
		}
		if os.WriteFile(pidFile+".lock", []byte("writing"), 0600) != nil {
			return 2
		}
		fmt.Println(`{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"authenticated":true}}`)
		if _, err := io.Copy(io.Discard, os.Stdin); err != nil {
			return 2
		}
		if os.Remove(pidFile+".lock") != nil {
			return 2
		}
		return 0
	case "exit":
		return 3
	case "invalid":
		fmt.Println(`{"jsonrpc":"2.0","id":1,"result":{}}`)
	case "rpc-error":
		fmt.Println(`{"jsonrpc":"2.0","id":1,"error":{"code":-32603,"message":"raw-secret cannot initialize"}}`)
	case "timeout":
		fmt.Println(`{"jsonrpc":"2.0","id":2,"result":{"protocolVersion":1,"authenticated":true}}`)
	default:
		fmt.Printf(`{"jsonrpc":"2.0","id":1,"result":%s}`+"\n", os.Getenv("AGENTD_TEST_ACP_PROBE_RESULT"))
	}
	time.Sleep(30 * time.Second)
	return 0
}

func TestProbeReapsWorkerHoldingOutputAfterLauncherExit(t *testing.T) {
	for _, mode := range []string{"orphan-output", "orphan-response"} {
		t.Run(mode, func(t *testing.T) { testProbeLauncherExit(t, mode) })
	}
}

func testProbeLauncherExit(t *testing.T, mode string) {
	dir := t.TempDir()
	pidFile := filepath.Join(dir, "probe.pid")
	t.Setenv("HOME", dir)
	t.Setenv("USERPROFILE", dir)
	t.Setenv(probeFixtureEnv, pidFile)
	t.Setenv("AGENTD_TEST_ACP_PROBE_SCENARIO", mode)
	t.Setenv("GORACE", "atexit_sleep_ms=0")
	d := New(Spec{ID: "probe", Args: []string{"--probe-stdio"},
		EnvAllowlist: []string{probeFixtureEnv, "AGENTD_TEST_ACP_PROBE_SCENARIO", "GORACE"}})
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	start := time.Now()
	desc := &pb.RuntimeDescriptor{Capabilities: d.capabilities()}
	d.probeInitialize(ctx, os.Args[0], pb.ProbeLevel_PROBE_LEVEL_MODELS, desc)
	if _, err := os.Stat(pidFile + ".ready"); err != nil {
		t.Fatal("fixture did not start its worker", err)
	}
	assertProbeReaped(t, pidFile)
	// A killed worker releases its lock even in containers where init
	// does not immediately reap orphaned processes.
	release, err := filelock.Acquire(pidFile + ".lock")
	if err != nil {
		t.Fatal(err)
	}
	release()
	if elapsed := time.Since(start); elapsed >= 3*time.Second {
		t.Fatalf("probe waited %v after launcher exit, issue=%s", elapsed, desc.GetModelCatalogIssue())
	}
	if mode == "orphan-response" {
		if !desc.GetAuthenticated() {
			t.Fatal("lost the launcher's final initialize reply")
		}
	} else if desc.GetModelCatalogIssue() != pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_HANDSHAKE_FAILED {
		t.Fatalf("launcher exited without a reply: issue=%s", desc.GetModelCatalogIssue())
	}
}

func TestProbeLevels(t *testing.T) {
	const topModels = `{"protocolVersion":1,"account":{"email":"user@example.invalid","token":"raw-secret"},"authMethods":[{"id":"login"}],"agentCapabilities":{"loadSession":true,"mcpCapabilities":{"http":true},"_meta":{"_session/steering":{"supported":true}}},"models":[{"modelId":"one","name":"First","contextWindow":100,"reasoningEfforts":["high"]},{"id":"two","displayName":"Second","isDefault":true,"contextWindow":"unsupported","context_window":200},{"id":"two"},{"name":"missing id"}]}`
	for _, tc := range []struct {
		name, scenario, result, label string
		level                         pb.ProbeLevel
		ready, resume, http, steer    bool
		modelIDs                      []string
	}{
		{name: "unspecified", resume: true, http: true, steer: true, level: pb.ProbeLevel_PROBE_LEVEL_UNSPECIFIED},
		{name: "local", resume: true, http: true, steer: true, level: pb.ProbeLevel_PROBE_LEVEL_LOCAL},
		{name: "no_advertised_auth_methods", result: `{"protocolVersion":1,"authMethods":[]}`, level: pb.ProbeLevel_PROBE_LEVEL_ACCOUNT},
		{name: "provider_metadata_only", result: `{"protocolVersion":1,"account":{"provider":"fixture","type":"api_key"}}`, level: pb.ProbeLevel_PROBE_LEVEL_ACCOUNT},
		{name: "advertised_login", result: `{"protocolVersion":1,"authMethods":[{"id":"device","name":"Device sign-in"}]}`, level: pb.ProbeLevel_PROBE_LEVEL_ACCOUNT},
		{name: "explicit_not_ready", result: `{"protocolVersion":1,"authenticated":false,"authMethods":[]}`, level: pb.ProbeLevel_PROBE_LEVEL_ACCOUNT},
		{name: "explicit_ready", result: `{"protocolVersion":1,"authenticated":true,"authMethods":[{"id":"device"}]}`, ready: true, level: pb.ProbeLevel_PROBE_LEVEL_ACCOUNT},
		{name: "null_account", result: `{"protocolVersion":1,"account":null}`, level: pb.ProbeLevel_PROBE_LEVEL_ACCOUNT},
		{name: "account_omits_models", result: topModels, ready: true, resume: true, http: true, steer: true, label: "user@example.invalid", level: pb.ProbeLevel_PROBE_LEVEL_ACCOUNT},
		{name: "top_level_models", result: topModels, ready: true, resume: true, http: true, steer: true, label: "user@example.invalid", level: pb.ProbeLevel_PROBE_LEVEL_MODELS, modelIDs: []string{"one", "two"}},
		{name: "capability_models", result: `{"protocolVersion":1,"agentCapabilities":{"load_session":true,"sessionCapabilities":{"steering":{"supported":true}},"models":{"availableModels":[{"modelId":"nested","name":"Nested"}]}}}`,
			resume: true, steer: true, level: pb.ProbeLevel_PROBE_LEVEL_MODELS, modelIDs: []string{"nested"}},
		{name: "exit", scenario: "exit", resume: true, http: true, steer: true, level: pb.ProbeLevel_PROBE_LEVEL_ACCOUNT},
		{name: "invalid", scenario: "invalid", resume: true, http: true, steer: true, level: pb.ProbeLevel_PROBE_LEVEL_MODELS},
		{name: "rpc_error", scenario: "rpc-error", resume: true, http: true, steer: true, level: pb.ProbeLevel_PROBE_LEVEL_ACCOUNT},
		{name: "timeout", scenario: "timeout", resume: true, http: true, steer: true, level: pb.ProbeLevel_PROBE_LEVEL_MODELS},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			pidFile := filepath.Join(dir, "probe.pid")
			t.Setenv("HOME", dir)
			t.Setenv("USERPROFILE", dir)
			t.Setenv(probeFixtureEnv, pidFile)
			t.Setenv("AGENTD_TEST_ACP_PROBE_SCENARIO", tc.scenario)
			t.Setenv("AGENTD_TEST_ACP_PROBE_RESULT", tc.result)
			t.Setenv("GORACE", "atexit_sleep_ms=0")
			executable, err := os.Executable()
			if err != nil {
				t.Fatal(err)
			}
			d := New(Spec{ID: "probe", Executable: executable, Args: []string{"--probe-stdio"}, VersionArgs: []string{"--probe-version"}, SupportsSteer: true})
			start := time.Now()
			desc, err := d.Probe(t.Context(), tc.level)
			if err != nil || !desc.GetInstalled() || desc.GetVersion() != "1.2.3 fixture" ||
				desc.GetAuthenticated() != tc.ready || desc.GetAccountLabel() != tc.label {
				t.Fatalf("unexpected descriptor %v, err %v", desc, err)
			}
			want := pb.RuntimeAuthState_RUNTIME_AUTH_STATE_NOT_PROBED
			switch {
			case tc.scenario != "":
				want = pb.RuntimeAuthState_RUNTIME_AUTH_STATE_PROBE_FAILED
			case tc.ready:
				want = pb.RuntimeAuthState_RUNTIME_AUTH_STATE_AUTHENTICATED
			case tc.name == "explicit_not_ready" || tc.name == "null_account":
				want = pb.RuntimeAuthState_RUNTIME_AUTH_STATE_UNAUTHENTICATED
			case tc.result != "":
				want = pb.RuntimeAuthState_RUNTIME_AUTH_STATE_UNKNOWN
			}
			if desc.GetAuthState() != want || !desc.GetProbedAt().IsValid() ||
				(desc.GetProbeError() != "") != (want == pb.RuntimeAuthState_RUNTIME_AUTH_STATE_PROBE_FAILED) ||
				strings.Contains(desc.GetProbeError(), "raw-secret") {
				t.Fatalf("unexpected readiness %v", desc)
			}
			if tc.level != pb.ProbeLevel_PROBE_LEVEL_MODELS && (desc.GetModelCatalogState() != pb.ModelCatalogState_MODEL_CATALOG_STATE_NOT_PROBED || desc.GetModelCatalogIssue() != 0) {
				t.Fatalf("shallow probe returned catalog status: %v", desc)
			}
			if tc.scenario == "timeout" && (time.Since(start) < 5*time.Second || time.Since(start) > 9*time.Second) {
				t.Fatalf("expected bounded ACP handshake, elapsed %v", time.Since(start))
			}
			caps := desc.GetCapabilities()
			if caps.GetSupportsResume() != tc.resume || caps.GetSupportsMcpHttp() != tc.http || caps.GetSupportsSteer() != tc.steer {
				t.Fatalf("unexpected capabilities %v", caps)
			}
			var ids []string
			for _, model := range desc.Models {
				ids = append(ids, model.Id)
			}
			if !slices.Equal(ids, tc.modelIDs) {
				t.Fatalf("models %v, want IDs %v", desc.Models, tc.modelIDs)
			}
			if tc.name == "top_level_models" {
				first := desc.Models[0]
				if first.DisplayName != "First" || first.ContextWindow != 100 ||
					!slices.Equal(first.ReasoningEfforts, []string{"high"}) || desc.Models[1].DisplayName != "Second" || desc.Models[1].GetContextWindow() != 200 ||
					first.GetIsDefault() || !desc.Models[1].GetIsDefault() || desc.GetDefaultModel() != "two" {
					t.Fatalf("unexpected model details %v", desc.Models)
				}
			}
			if tc.scenario == "" && tc.result == "" {
				if _, err := os.Stat(pidFile); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("local probe started an ACP handshake: %v", err)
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

func TestGeminiBuiltinPreset(t *testing.T) {
	for _, spec := range BuiltinPresets() {
		if spec.ID != "gemini" {
			continue
		}
		if spec.DisplayName != "Gemini CLI (ACP)" || spec.Executable != "gemini" ||
			!slices.Equal(spec.Args, []string{"--acp"}) || !slices.Equal(spec.VersionArgs, []string{"--version"}) ||
			spec.Source != "builtin" || spec.SupportsSteer || spec.Attribution != pb.AttributionTier_ATTRIBUTION_TIER_OPAQUE {
			t.Fatalf("unexpected Gemini preset: %+v", spec)
		}
		return
	}
	t.Fatal("Gemini preset missing")
}

func TestExampleRuntimeManifests(t *testing.T) {
	manifests, err := config.LoadRuntimeManifests("../../../examples/runtimes.d")
	if err != nil {
		t.Fatal(err)
	}
	expected := map[string][]string{
		"cursor-sdk":   {"agentd-cursor-sdk"},
		"bub":          {"bub", "acp"},
		"dim":          {"dima", "acp"},
		"fx":           {"fx", "acp"},
		"minimax-code": {"mcode", "acp"},
		"vibe":         {"vibe-acp"},
		"oi":           {"oi", "rpc"},
		"qwen-code":    {"qwen", "--acp"},
		"cursor-agent": {"cursor-agent", "acp"},
		"copilot-cli":  {"copilot", "--acp"},
		"kiro-cli":     {"kiro-cli", "acp"},
		"hermes":       {"hermes", "acp"},
	}
	for _, manifest := range manifests {
		spec := SpecFromManifest(manifest)
		command, exists := expected[spec.ID]
		if !exists || manifest.APIVersion != "agentd.dev/v1" || manifest.Kind != "RuntimeManifest" ||
			manifest.Spec.ProtocolFamily != "acp" || spec.DisplayName == "" || spec.DisplayName == spec.ID ||
			spec.Executable != command[0] || !slices.Equal(spec.Args, command[1:]) ||
			!slices.Equal(spec.VersionArgs, []string{"--version"}) || spec.Source != "manifest" {
			t.Fatalf("unexpected manifest %+v converted to %+v", manifest, spec)
		}
		if spec.ID == "cursor-sdk" && (!spec.DisableMCP || !spec.SupportsResume || !spec.SupportsSteer || !slices.Equal(spec.EnvAllowlist, []string{"CURSOR_API_KEY"})) {
			t.Fatalf("invalid SDK integration: %+v", spec)
		}
		delete(expected, spec.ID)
	}
	if len(expected) != 0 {
		t.Fatalf("missing manifests: %v", expected)
	}
}

func TestProbeReadsModelStateWithoutInferringAuthentication(t *testing.T) {
	raw := json.RawMessage(`{
		"protocolVersion": 1,
		"authMethods": [{"id": "provider-login"}],
		"_meta": {"modelState": {
			"currentModelId": "selected",
			"availableModels": [{"modelId": "selected"}, {"modelId": "alternate"}]
		}}
	}`)
	desc := &pb.RuntimeDescriptor{Capabilities: &pb.RuntimeCapabilities{}, ProbeError: "initialize pending"}
	init, err := parseHandshake(raw)
	if err != nil {
		t.Fatal(err)
	}
	applyProbeMetadata(desc, pb.ProbeLevel_PROBE_LEVEL_MODELS, init.extra)
	if desc.GetAuthState() != pb.RuntimeAuthState_RUNTIME_AUTH_STATE_UNKNOWN ||
		desc.GetProbeError() != "" || desc.GetDefaultModel() != "selected" || len(desc.GetModels()) != 2 ||
		!desc.GetModels()[0].GetIsDefault() || desc.GetModels()[1].GetIsDefault() {
		t.Fatalf("unexpected descriptor: %v", desc)
	}
}
