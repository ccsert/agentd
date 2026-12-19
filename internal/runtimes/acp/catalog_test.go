package acp

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestACPModelCatalogEvidence(t *testing.T) {
	setupDiscoveryHome(t)
	const (
		available = pb.ModelCatalogState_MODEL_CATALOG_STATE_AVAILABLE
		empty     = pb.ModelCatalogState_MODEL_CATALOG_STATE_EMPTY
		unknown   = pb.ModelCatalogState_MODEL_CATALOG_STATE_UNKNOWN
		failed    = pb.ModelCatalogState_MODEL_CATALOG_STATE_FAILED
		partial   = pb.ModelCatalogState_MODEL_CATALOG_STATE_PARTIAL
		missing   = pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_NOT_REPORTED
		invalid   = pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_INVALID_RESPONSE
		request   = pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_REQUEST_FAILED
	)
	for _, tc := range []struct {
		name, handshake string
		native          nativeDiscovery
		reply           map[string]string
		state           pb.ModelCatalogState
		issue           pb.ModelCatalogIssue
		ids             []string
	}{
		{"unreported", `{"authMethods":[{"id":"device"}],"currentModelId":"selected"}`, nil, nil, unknown, missing, nil},
		{"malformed auth", `{"authenticated":"invalid","account":{"authenticated":"invalid"},"models":[]}`, nil, nil, empty, 0, nil},
		{"empty", `{"models":[]}`, nil, nil, empty, 0, nil},
		{"nested empty", `{"_meta":{"modelState":{"availableModels":[]}}}`, nil, nil, empty, 0, nil},
		{"missing list", `{"models":{"currentModelId":"one"}}`, nil, nil, unknown, missing, nil},
		{"invalid", `{"models":"raw-secret"}`, nil, nil, failed, invalid, nil},
		{"invalid entries", `{"models":[{},null]}`, nil, nil, failed, invalid, nil},
		{"partial", `{"models":[{"id":"one"},{"id":42}]}`, nil, nil, partial, invalid, []string{"one"}},
		{"extensions", `{"models":[{"id":"one"}],"agentCapabilities":{"models":{"availableModels":[{"modelId":"two"}]}}}`,
			nil, nil, available, 0, []string{"one", "two"}},
		{"native and handshake", `{"models":[{"id":"p/a","contextWindow":4096},{"id":"p/b"}]}`, discoverOpenCode,
			map[string]string{"--standalone models": "p/a\np/c\n", "debug config": `{"model":"p/a"}`}, available, 0, []string{"p/a", "p/c", "p/b"}},
		{"native fails", `{"models":[{"id":"p/a"}]}`, discoverOpenCode, nil, partial, request, []string{"p/a"}},
		{"native invalid", `{}`, discoverOpenCode, map[string]string{"--standalone models": "raw-secret"}, failed, invalid, nil},
		{"native fallback", `{}`, discoverOpenCode, map[string]string{"models --pure": "p/a"}, available, 0, []string{"p/a"}},
		{"unsupported command", `{}`, discoverGemini, map[string]string{"--help": "Usage: agent [prompt]"}, unknown, missing, nil},
		{"gemini empty", `{}`, discoverGemini, map[string]string{"--help": "--list-models", "--list-models -o json": "[]"}, empty, 0, nil},
		{"gemini broken", `{}`, discoverGemini, map[string]string{"--help": "--list-models", "--list-models -o json": "null"}, failed, invalid, nil},
		{"gemini mixed", `{}`, discoverGemini, map[string]string{"--help": "--list-models", "--list-models -o json": `[{"id":"one"},42]`}, partial, invalid, []string{"one"}},
		{"gemini valid", `{}`, discoverGemini, map[string]string{"--help": "gemini models [options]", "models -o json": `[{"id":"two"}]`}, available, 0, []string{"two"}},
		{"configuration only", `{}`, discoverKimi, map[string]string{"provider list --json": `{"models":{"one":{"model":"sample"}}}`}, partial, 0, []string{"one"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var extra probeExtensions
			if err := json.Unmarshal([]byte(tc.handshake), &extra); err != nil {
				t.Fatal(err)
			}
			desc := &pb.RuntimeDescriptor{}
			applyProbeMetadata(desc, pb.ProbeLevel_PROBE_LEVEL_MODELS, extra)
			if tc.native != nil {
				tc.native(fixtureNativeProbe(tc.reply), true).apply(desc)
			}
			var ids []string
			for _, model := range desc.Models {
				ids = append(ids, model.Id)
			}
			if desc.GetAuthState() != pb.RuntimeAuthState_RUNTIME_AUTH_STATE_UNKNOWN || desc.GetAuthenticated() ||
				desc.GetModelCatalogState() != tc.state || desc.GetModelCatalogIssue() != tc.issue || !slices.Equal(ids, tc.ids) || strings.Contains(desc.String(), "raw-secret") {
				t.Fatalf("got %v, want %v %v %q and unknown auth", desc, tc.state, tc.issue, tc.ids)
			}
			if tc.name == "native and handshake" && (desc.Models[0].GetContextWindow() != 4096 || !desc.Models[0].GetIsDefault()) {
				t.Fatalf("lost handshake metadata: %v", desc)
			}
		})
	}
}

func runNativeCatalogFixture(mode, pidFile string) int {
	switch strings.Join(os.Args[1:], " ") {
	case "--help":
		fmt.Println("Usage: agent --list-models")
	case "--list-models -o json", "--standalone models":
		if os.WriteFile(pidFile, []byte(strconv.Itoa(os.Getpid())), 0600) != nil {
			return 2
		}
		switch mode {
		case "timeout":
			time.Sleep(30 * time.Second)
		case "failure":
			fmt.Println("raw-secret")
			return 2
		case "truncated":
			fmt.Println(strings.Repeat("x", maxNativeProbeOutput+1))
		case "opencode":
			fmt.Println("p/a")
		default:
			fmt.Println(`[{"id":"native"}]`)
		}
	case "--standalone auth list --format json":
		fmt.Println(`[{"connections":[{"type":"credential","id":"raw-secret"}]}]`)
	case "--standalone debug config":
		fmt.Println(`{"model":"p/a"}`)
	case "--profile acp --dump-config":
		if os.WriteFile(pidFile, []byte(strconv.Itoa(os.Getpid())), 0600) != nil {
			return 2
		}
		switch mode {
		case "dsh-config":
			fmt.Println(`- name: "@deepseek-ai/dsh-llm-pi-ai"
  config:
    providers:
      fixture:
        apiKey: fixture-secret
        models:
          - id: custom/model
            contextWindow: 65536
            reasoningEfforts:
              low: {}
              high: 4096
- name: "@deepseek-ai/dsh-acp"
  config:
    provider: deepseek-official
    model: deepseek-v4-flash`)
		case "dsh-empty":
			fmt.Println(`[]`)
		default:
			fmt.Println("raw-secret")
			return 2
		}
	case "models":
		if os.WriteFile(pidFile, []byte(strconv.Itoa(os.Getpid())), 0600) != nil {
			return 2
		}
		switch mode {
		case "antigravity-ok":
			fmt.Println("neon-id\tNeon\nflash-id\tFlash")
		case "antigravity-empty":
		case "antigravity-invalid":
			fmt.Println("not-a-tsv-catalog")
		case "antigravity-timeout":
			time.Sleep(30 * time.Second)
		default:
			fmt.Println("raw-secret")
			return 2
		}
	case "usage":
		if os.WriteFile(pidFile+".usage", []byte(strconv.Itoa(os.Getpid())), 0600) != nil {
			return 2
		}
		fmt.Println("Gemini Models\tWeekly Limit Remaining\t50%\t2026-12-09T12:00:00Z")
	default:
		return 2
	}
	return 0
}

func TestACPProbeNativeCatalogHandoff(t *testing.T) {
	const (
		available   = pb.ModelCatalogState_MODEL_CATALOG_STATE_AVAILABLE
		failed      = pb.ModelCatalogState_MODEL_CATALOG_STATE_FAILED
		partial     = pb.ModelCatalogState_MODEL_CATALOG_STATE_PARTIAL
		handshake   = pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_HANDSHAKE_FAILED
		timeout     = pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_TIMEOUT
		truncated   = pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_TRUNCATED
		request     = pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_REQUEST_FAILED
		ready       = pb.RuntimeAuthState_RUNTIME_AUTH_STATE_AUTHENTICATED
		notReady    = pb.RuntimeAuthState_RUNTIME_AUTH_STATE_UNAUTHENTICATED
		unknown     = pb.RuntimeAuthState_RUNTIME_AUTH_STATE_UNKNOWN
		probeFailed = pb.RuntimeAuthState_RUNTIME_AUTH_STATE_PROBE_FAILED
	)
	for _, tc := range []struct {
		name, scenario, result, native string
		auth                           pb.RuntimeAuthState
		state                          pb.ModelCatalogState
		issue                          pb.ModelCatalogIssue
		want                           string
	}{
		{"opencode credentials", "", `{"protocolVersion":1}`, "opencode", unknown, available, 0, "p/a"},
		{"account denied", "", `{"protocolVersion":1,"authenticated":false}`, "ok", notReady, available, 0, "native"},
		{"native failure", "", `{"protocolVersion":1,"authenticated":true}`, "failure", ready, failed, request, ""},
		{"native output cap", "", `{"protocolVersion":1,"authenticated":true}`, "truncated", ready, failed, truncated, ""},
		{"slow native", "", `{"protocolVersion":1,"authenticated":true,"models":[{"id":"peer"}]}`, "timeout", ready, partial, timeout, "peer"},
		{"slow handshake", "timeout", "", "ok", probeFailed, partial, timeout, "native"},
		{"handshake error", "rpc-error", "", "ok", probeFailed, partial, handshake, "native"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := setupDiscoveryHome(t)
			t.Setenv("GORACE", "atexit_sleep_ms=0")
			exe, err := os.Executable()
			if err != nil {
				t.Fatal(err)
			}
			pidFile := filepath.Join(dir, "probe.pid")
			t.Setenv(probeFixtureEnv, pidFile)
			t.Setenv("AGENTD_TEST_ACP_PROBE_SCENARIO", tc.scenario)
			t.Setenv("AGENTD_TEST_ACP_PROBE_RESULT", tc.result)
			t.Setenv("AGENTD_TEST_NATIVE_CATALOG", tc.native)
			spec := Spec{ID: "gemini", discover: discoverGemini, Executable: exe, VersionArgs: []string{"--probe-version"}, Args: []string{"--probe-stdio"}}
			if tc.native == "opencode" {
				spec.ID, spec.discover = "opencode", discoverOpenCode
			}
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			desc, err := New(spec).Probe(ctx, pb.ProbeLevel_PROBE_LEVEL_MODELS)
			assertProbeReaped(t, pidFile)
			assertProbeReaped(t, pidFile+".native")
			if err != nil || ctx.Err() != nil || desc.GetModelCatalogState() != tc.state || desc.GetModelCatalogIssue() != tc.issue ||
				desc.GetAuthenticated() != (tc.auth == ready) || desc.GetAuthState() != tc.auth || strings.Contains(desc.String(), "raw-secret") {
				t.Fatalf("probe %v, error %v, parent %v", desc, err, ctx.Err())
			}
			if (tc.want == "" && len(desc.Models) != 0) || (tc.want != "" && (len(desc.Models) != 1 || desc.Models[0].GetId() != tc.want)) {
				t.Fatalf("probe models %v, want %q", desc.Models, tc.want)
			}
		})
	}
}

func TestGeminiProbeFinishesIndexBeforeDiscovery(t *testing.T) {
	dir := setupDiscoveryHome(t)
	t.Setenv("GORACE", "atexit_sleep_ms=0")
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	pid := filepath.Join(dir, "probe.pid")
	t.Setenv(probeFixtureEnv, pid)
	t.Setenv("AGENTD_TEST_ACP_PROBE_SCENARIO", "finish-index")
	t.Setenv("AGENTD_TEST_NATIVE_CATALOG", "ok")
	d := New(Spec{ID: "gemini", Source: "builtin", discover: discoverGemini, Executable: exe, VersionArgs: []string{"--probe-version"}, Args: []string{"--probe-stdio"}})
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	desc, err := d.Probe(ctx, pb.ProbeLevel_PROBE_LEVEL_MODELS)
	assertProbeReaped(t, pid)
	assertProbeReaped(t, pid+".native")
	if err != nil || ctx.Err() != nil || !desc.GetAuthenticated() || desc.GetModelCatalogState() != pb.ModelCatalogState_MODEL_CATALOG_STATE_AVAILABLE {
		t.Fatalf("probe %v: %v", desc, err)
	}
	if _, err := os.Stat(pid + ".lock"); !os.IsNotExist(err) {
		t.Fatalf("project index still locked: %v", err)
	}
}

func TestACPShortProbeDeadline(t *testing.T) {
	dir := setupDiscoveryHome(t)
	t.Setenv("GORACE", "atexit_sleep_ms=0")
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	pidFile := filepath.Join(dir, "probe.pid")
	t.Setenv(probeFixtureEnv, pidFile)
	t.Setenv("AGENTD_TEST_ACP_PROBE_SCENARIO", "timeout")
	d := New(Spec{ID: "probe", Executable: exe, VersionArgs: []string{"--probe-version"}, Args: []string{"--probe-stdio"}})
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	desc, err := d.Probe(ctx, pb.ProbeLevel_PROBE_LEVEL_MODELS)
	assertProbeReaped(t, pidFile)
	if err != nil || ctx.Err() != nil || desc.GetModelCatalogIssue() != pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_TIMEOUT ||
		desc.GetModelCatalogState() != pb.ModelCatalogState_MODEL_CATALOG_STATE_FAILED || desc.GetAuthState() != pb.RuntimeAuthState_RUNTIME_AUTH_STATE_PROBE_FAILED {
		t.Fatalf("probe %v, error %v, parent %v", desc, err, ctx.Err())
	}
}

func TestCatalogOnlyUsesStandaloneListing(t *testing.T) {
	dir := setupDiscoveryHome(t)
	t.Setenv("GORACE", "atexit_sleep_ms=0")
	pid := filepath.Join(dir, "probe.pid")
	t.Setenv(probeFixtureEnv, pid)
	t.Setenv("AGENTD_TEST_ACP_PROBE_SCENARIO", "timeout")
	t.Setenv("AGENTD_TEST_NATIVE_CATALOG", "opencode")
	specs := BuiltinPresets()
	spec := specs[slices.IndexFunc(specs, func(s Spec) bool { return s.ID == "opencode" })]
	spec.Executable = os.Args[0]
	spec.Args = []string{"--probe-stdio"}
	spec.VersionArgs = []string{"--probe-version"}
	ctx, cancel := context.WithTimeout(spi.WithCatalogOnly(t.Context()), 3*time.Second)
	defer cancel()
	d, err := New(spec).Probe(ctx, pb.ProbeLevel_PROBE_LEVEL_MODELS)
	if err != nil || d.GetDefaultModel() != "p/a" || len(d.GetModels()) != 1 || d.GetAuthState() != pb.RuntimeAuthState_RUNTIME_AUTH_STATE_NOT_PROBED {
		t.Fatalf("catalog: %v auth=%v count=%d", err, d.GetAuthState(), len(d.GetModels()))
	}
	if _, err := os.Stat(pid); !os.IsNotExist(err) {
		t.Fatal("started a redundant handshake")
	}
}

func TestDSHCatalogOnlyFastPathAndFallback(t *testing.T) {
	const (
		available   = pb.ModelCatalogState_MODEL_CATALOG_STATE_AVAILABLE
		partial     = pb.ModelCatalogState_MODEL_CATALOG_STATE_PARTIAL
		notProbed   = pb.RuntimeAuthState_RUNTIME_AUTH_STATE_NOT_PROBED
		ready       = pb.RuntimeAuthState_RUNTIME_AUTH_STATE_AUTHENTICATED
		requestFail = pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_REQUEST_FAILED
		modelsLevel = pb.ProbeLevel_PROBE_LEVEL_MODELS
		acctLevel   = pb.ProbeLevel_PROBE_LEVEL_ACCOUNT
	)
	specs := BuiltinPresets()
	base := specs[slices.IndexFunc(specs, func(s Spec) bool { return s.ID == "dsh" })]
	base.Executable = os.Args[0]
	base.Args = []string{"--probe-stdio"}
	base.VersionArgs = []string{"--probe-version"}

	for _, tc := range []struct {
		name, mode, result string
		level              pb.ProbeLevel
		catalogOnly        bool
		wantHandshake      bool
		wantDump           bool
		wantAuth           pb.RuntimeAuthState
		wantState          pb.ModelCatalogState
		wantIssue          pb.ModelCatalogIssue
		wantDefault        string
		wantModels         int
	}{
		{"config hit skips handshake", "dsh-config", "", modelsLevel, true, false, true, notProbed, partial, 0, `["deepseek-official","deepseek-v4-flash"]`, 2},
		{"empty config falls back", "dsh-empty", `{"protocolVersion":1,"authenticated":true,"models":[{"id":"peer"}]}`, modelsLevel, true, true, true, ready, available, 0, "", 1},
		{"dump failure falls back", "dsh-fail", `{"protocolVersion":1,"authenticated":true,"models":[{"id":"peer"}]}`, modelsLevel, true, true, true, ready, partial, requestFail, "", 1},
		{"full models probe unchanged", "dsh-config", `{"protocolVersion":1,"authenticated":true}`, modelsLevel, false, true, true, ready, partial, 0, `["deepseek-official","deepseek-v4-flash"]`, 2},
		{"account probe unchanged", "dsh-config", `{"protocolVersion":1,"authenticated":true}`, acctLevel, true, true, false, ready, pb.ModelCatalogState_MODEL_CATALOG_STATE_NOT_PROBED, 0, "", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := setupDiscoveryHome(t)
			t.Setenv("GORACE", "atexit_sleep_ms=0")
			pid := filepath.Join(dir, "probe.pid")
			t.Setenv(probeFixtureEnv, pid)
			t.Setenv("AGENTD_TEST_ACP_PROBE_SCENARIO", "")
			t.Setenv("AGENTD_TEST_ACP_PROBE_RESULT", tc.result)
			t.Setenv("AGENTD_TEST_NATIVE_CATALOG", tc.mode)
			ctx := t.Context()
			if tc.catalogOnly {
				ctx = spi.WithCatalogOnly(ctx)
			}
			ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
			defer cancel()
			desc, err := New(base).Probe(ctx, tc.level)
			if err != nil {
				t.Fatalf("probe error: %v", err)
			}
			_, handshakeErr := os.Stat(pid)
			if (handshakeErr == nil) != tc.wantHandshake {
				t.Fatalf("handshake ran=%t want=%t (err=%v)", handshakeErr == nil, tc.wantHandshake, handshakeErr)
			}
			_, dumpErr := os.Stat(pid + ".native")
			if (dumpErr == nil) != tc.wantDump {
				t.Fatalf("dump-config ran=%t want=%t (err=%v)", dumpErr == nil, tc.wantDump, dumpErr)
			}
			if tc.wantHandshake {
				assertProbeReaped(t, pid)
			}
			if tc.wantDump {
				assertProbeReaped(t, pid+".native")
			}
			if desc.GetAuthState() != tc.wantAuth || desc.GetAuthenticated() != (tc.wantAuth == ready) ||
				desc.GetModelCatalogState() != tc.wantState || desc.GetModelCatalogIssue() != tc.wantIssue ||
				desc.GetDefaultModel() != tc.wantDefault || len(desc.GetModels()) != tc.wantModels ||
				strings.Contains(desc.String(), "fixture-secret") || strings.Contains(desc.String(), "raw-secret") {
				t.Fatalf("unexpected desc: %v", desc)
			}
		})
	}
}

func TestAntigravityCatalogOnlyFastPath(t *testing.T) {
	const (
		available   = pb.ModelCatalogState_MODEL_CATALOG_STATE_AVAILABLE
		failed      = pb.ModelCatalogState_MODEL_CATALOG_STATE_FAILED
		notProbed   = pb.RuntimeAuthState_RUNTIME_AUTH_STATE_NOT_PROBED
		ready       = pb.RuntimeAuthState_RUNTIME_AUTH_STATE_AUTHENTICATED
		notReady    = pb.RuntimeAuthState_RUNTIME_AUTH_STATE_UNAUTHENTICATED
		requestFail = pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_REQUEST_FAILED
		invalid     = pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_INVALID_RESPONSE
		timeout     = pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_TIMEOUT
		modelsLevel = pb.ProbeLevel_PROBE_LEVEL_MODELS
		acctLevel   = pb.ProbeLevel_PROBE_LEVEL_ACCOUNT
	)
	specs := BuiltinPresets()
	base := specs[slices.IndexFunc(specs, func(s Spec) bool { return s.ID == "antigravity" })]
	base.Executable = os.Args[0]
	base.Args = []string{"--probe-stdio"}
	base.VersionArgs = []string{"--probe-version"}

	for _, tc := range []struct {
		name, mode, result string
		level              pb.ProbeLevel
		catalogOnly        bool
		budget             time.Duration
		wantHandshake      bool
		wantModelsCmd      bool
		wantUsage          bool
		wantAuth           pb.RuntimeAuthState
		wantState          pb.ModelCatalogState
		wantIssue          pb.ModelCatalogIssue
		wantDefault        string
		wantModels         int
	}{
		{"models hit skips usage and handshake", "antigravity-ok", "", modelsLevel, true, 3 * time.Second, false, true, false, notProbed, available, 0, "neon-id", 2},
		{"models failure skips usage and handshake", "antigravity-fail", "", modelsLevel, true, 3 * time.Second, false, true, false, notProbed, failed, requestFail, "", 0},
		{"models empty skips usage and handshake", "antigravity-empty", "", modelsLevel, true, 3 * time.Second, false, true, false, notProbed, failed, invalid, "", 0},
		{"models invalid skips usage and handshake", "antigravity-invalid", "", modelsLevel, true, 3 * time.Second, false, true, false, notProbed, failed, invalid, "", 0},
		{"models timeout skips usage and handshake", "antigravity-timeout", "", modelsLevel, true, time.Second, false, true, false, notProbed, failed, timeout, "", 0},
		{"full models probe keeps handshake and quota", "antigravity-ok", `{"protocolVersion":1}`, modelsLevel, false, 3 * time.Second, true, true, true, ready, available, 0, "neon-id", 2},
		{"full models probe keeps explicit auth denial", "antigravity-ok", `{"protocolVersion":1,"authenticated":false}`, modelsLevel, false, 3 * time.Second, true, true, true, notReady, available, 0, "neon-id", 2},
		{"account probe ignores catalogOnly and checks quota", "antigravity-ok", `{"protocolVersion":1}`, acctLevel, true, 3 * time.Second, true, false, true, ready, pb.ModelCatalogState_MODEL_CATALOG_STATE_NOT_PROBED, 0, "", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := setupDiscoveryHome(t)
			settings := filepath.Join(dir, ".gemini", "antigravity-cli")
			if err := os.MkdirAll(settings, 0700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(settings, "settings.json"), []byte(`{"model":"Neon"}`), 0600); err != nil {
				t.Fatal(err)
			}
			t.Setenv("GORACE", "atexit_sleep_ms=0")
			pid := filepath.Join(dir, "probe.pid")
			t.Setenv(probeFixtureEnv, pid)
			t.Setenv("AGENTD_TEST_ACP_PROBE_SCENARIO", "")
			t.Setenv("AGENTD_TEST_ACP_PROBE_RESULT", tc.result)
			t.Setenv("AGENTD_TEST_NATIVE_CATALOG", tc.mode)
			ctx := t.Context()
			if tc.catalogOnly {
				ctx = spi.WithCatalogOnly(ctx)
			}
			ctx, cancel := context.WithTimeout(ctx, tc.budget)
			defer cancel()
			desc, err := New(base).Probe(ctx, tc.level)
			if err != nil {
				t.Fatalf("probe error: %v", err)
			}
			_, handshakeErr := os.Stat(pid)
			if (handshakeErr == nil) != tc.wantHandshake {
				t.Fatalf("handshake ran=%t want=%t (err=%v)", handshakeErr == nil, tc.wantHandshake, handshakeErr)
			}
			_, modelsErr := os.Stat(pid + ".native")
			if (modelsErr == nil) != tc.wantModelsCmd {
				t.Fatalf("models command ran=%t want=%t (err=%v)", modelsErr == nil, tc.wantModelsCmd, modelsErr)
			}
			_, usageErr := os.Stat(pid + ".native.usage")
			if (usageErr == nil) != tc.wantUsage {
				t.Fatalf("usage command ran=%t want=%t (err=%v)", usageErr == nil, tc.wantUsage, usageErr)
			}
			if tc.wantHandshake {
				assertProbeReaped(t, pid)
			}
			if tc.wantModelsCmd {
				assertProbeReaped(t, pid+".native")
			}
			if tc.wantUsage {
				assertProbeReaped(t, pid+".native.usage")
			}
			if desc.GetAuthState() != tc.wantAuth || desc.GetAuthenticated() != (tc.wantAuth == ready) ||
				desc.GetModelCatalogState() != tc.wantState || desc.GetModelCatalogIssue() != tc.wantIssue ||
				desc.GetDefaultModel() != tc.wantDefault || len(desc.GetModels()) != tc.wantModels ||
				desc.GetProbeError() != "" || strings.Contains(desc.String(), "raw-secret") {
				t.Fatalf("unexpected desc: %v", desc)
			}
			if tc.wantDefault != "" && !desc.Models[0].GetIsDefault() {
				t.Fatalf("expected default model flag on %v", desc.Models[0])
			}
		})
	}
}
