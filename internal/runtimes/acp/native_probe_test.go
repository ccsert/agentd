package acp

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func fixtureNativeProbe(responses map[string]string) nativeProbe {
	return func(args ...string) nativeReply {
		value, ok := responses[strings.Join(args, " ")]
		if !ok {
			return nativeReply{issue: pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_REQUEST_FAILED}
		}
		return nativeReply{raw: []byte(value)}
	}
}

func setupDiscoveryHome(t *testing.T) string {
	t.Helper()
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	t.Setenv("GEMINI_CLI_HOME", home)
	t.Setenv("GEMINI_MODEL", "")
	t.Setenv("GEMINI_API_KEY", "")
	return home
}

func TestNativeDiscoveryModelsAndAuthentication(t *testing.T) {
	home := setupDiscoveryHome(t)
	settings := filepath.Join(home, ".gemini", "antigravity-cli")
	if err := os.MkdirAll(settings, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(settings, "settings.json"), []byte(`{"model":"Neon"}`), 0600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		id         string
		discover   nativeDiscovery
		responses  map[string]string
		modelIDs   []string
		def        string
		auth       bool
		configured bool
	}{
		{
			id: "opencode", discover: discoverOpenCode, configured: true, def: "provider/model", modelIDs: []string{"provider/model"},
			responses: map[string]string{
				"providers list --pure": "┌ Credentials\n● fixture oauth\n└  1 credential\n",
				"models --pure":         "banner\nprovider/model\nprovider/model\n",
				"debug config --pure":   `{"model":"provider/model","apiKey":"fixture-secret"}`,
			},
		},
		{
			id: "gemini", discover: discoverGemini, def: "auto", modelIDs: []string{"auto", "gemini-pro"},
			responses: map[string]string{
				"--help":                "  --list-models  List available Gemini models and exit.",
				"--list-models -o json": `[{"id":"auto","contextLimits":{"inputTokens":1048576}},{"modelId":"gemini-pro"}]`,
			},
		},
		{
			id: "kimi", discover: discoverKimi, configured: true, def: "selected", modelIDs: []string{"other", "selected"},
			responses: map[string]string{
				"provider list --json": `{"models":{"selected":{"provider":"fixture","model":"kimi-k3","maxContextSize":4096},
					"other":{"model":"fallback"}},"providers":{"fixture":{"apiKey":"fixture-secret"}}}`,
				"provider list": "fixture type=anthropic models=1\n\nDefault model: selected\n",
			},
		},
		{
			id: "antigravity", discover: discoverAntigravity, auth: true, def: "neon-id", modelIDs: []string{"neon-id", "flash-id"},
			responses: map[string]string{
				"models": "neon-id\tNeon\nflash-id\tFlash\n",
				"usage":  "Gemini Models\tWeekly Limit Remaining\t0%\t2026-12-09T12:00:00Z",
			},
		},
		{
			id: "grok", discover: discoverGrok, configured: true, def: "grok-4.5", modelIDs: []string{"grok-4.6", "grok-4.5"},
			responses: map[string]string{
				"models --help": "Usage: grok models [OPTIONS]",
				"models":        "Model 'grok-4.5' is using its own API key.\n\nDefault model: grok-4.5\n\nAvailable models:\n  - grok-4.6\n  * grok-4.5 (default)\n",
			},
		},
	} {
		t.Run(tc.id, func(t *testing.T) {
			desc := &pb.RuntimeDescriptor{AuthState: pb.RuntimeAuthState_RUNTIME_AUTH_STATE_UNKNOWN}
			result := tc.discover(fixtureNativeProbe(tc.responses), true)
			result.apply(desc)
			var ids []string
			for _, model := range desc.GetModels() {
				ids = append(ids, model.GetId())
				if model.GetIsDefault() != (model.GetId() == tc.def) {
					t.Fatalf("wrong default flag: %v", model)
				}
			}
			if !slices.Equal(ids, tc.modelIDs) || desc.GetDefaultModel() != tc.def ||
				desc.GetAuthenticated() != tc.auth || result.credentialsConfigured != tc.configured ||
				(desc.GetProbeError() != "") != tc.configured || strings.Contains(desc.String(), "fixture-secret") {
				t.Fatalf("wrong descriptor: %v", desc)
			}
			account := tc.discover(fixtureNativeProbe(tc.responses), false)
			if account.authenticated != tc.auth || account.credentialsConfigured != tc.configured || len(account.models) != 0 || account.defaultModel != "" {
				t.Fatalf("account-only probe disclosed a catalog: %+v", account)
			}
		})
	}
}

func TestPositionalModelProbesRequireAdvertisedCommands(t *testing.T) {
	setupDiscoveryHome(t)
	for _, discover := range []nativeDiscovery{discoverGemini, discoverGrok} {
		result := discover(func(args ...string) nativeReply {
			if args[len(args)-1] != "--help" {
				t.Fatalf("attempted an unsupported command: %v", args)
			}
			return nativeReply{raw: []byte("Usage: agent [prompt]")}
		}, true)
		if len(result.models) != 0 || result.authenticated {
			t.Fatalf("inferred readiness without a supported CLI command: %+v", result)
		}
	}
}

func TestNativeDiscoveryKeepsACPFallbackAndExplicitAccountState(t *testing.T) {
	for _, state := range []pb.RuntimeAuthState{
		pb.RuntimeAuthState_RUNTIME_AUTH_STATE_UNAUTHENTICATED,
		pb.RuntimeAuthState_RUNTIME_AUTH_STATE_PROBE_FAILED,
	} {
		desc := &pb.RuntimeDescriptor{
			AuthState: state, DefaultModel: "metadata", Models: []*pb.ModelDescriptor{{Id: "metadata", ContextWindow: 8192}, {Id: "extra"}},
		}
		(discovery{authenticated: true, models: []*pb.ModelDescriptor{{Id: "metadata", DisplayName: "Native model"}}}).apply(desc)
		if desc.GetAuthState() != state || desc.GetAuthenticated() || desc.GetDefaultModel() != "metadata" ||
			len(desc.GetModels()) != 2 || desc.Models[0].GetContextWindow() != 8192 || !desc.Models[0].GetIsDefault() {
			t.Fatalf("lost fallback or overrode explicit state: %v", desc)
		}
	}
}

func TestDSHProbePreservesNativeRouteIDs(t *testing.T) {
	const dump = `
- name: other-plugin
  config:
    provider:
      nested: ignored
- name: "@deepseek-ai/dsh-acp"
  disabled: excluded by the composed profile
  config:
    provider: disabled
    model: disabled
- name: "@deepseek-ai/dsh-llm-pi-ai"
  disabled: false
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
    model: deepseek-v4-flash
`
	result := discoverDSH(fixtureNativeProbe(map[string]string{"--profile acp --dump-config": dump}), true)
	desc := &pb.RuntimeDescriptor{AuthState: pb.RuntimeAuthState_RUNTIME_AUTH_STATE_UNKNOWN}
	result.apply(desc)
	if len(desc.GetModels()) != 2 || desc.GetDefaultModel() != `["deepseek-official","deepseek-v4-flash"]` ||
		desc.GetModelCatalogState() != pb.ModelCatalogState_MODEL_CATALOG_STATE_PARTIAL ||
		desc.GetAuthState() != pb.RuntimeAuthState_RUNTIME_AUTH_STATE_UNKNOWN ||
		desc.GetAuthenticated() || !desc.Models[1].GetIsDefault() || desc.Models[1].GetDisplayName() != "deepseek-v4-flash" || strings.Contains(desc.String(), "fixture-secret") {
		t.Fatalf("unexpected DSH discovery: %v", desc)
	}
	custom := desc.GetModels()[0]
	if custom.GetId() != `["fixture","custom/model"]` || custom.GetContextWindow() != 65536 ||
		!slices.Equal(custom.GetReasoningEfforts(), []string{"high", "low"}) {
		t.Fatalf("unexpected DSH model: %v", custom)
	}
}

func TestDSHBuiltinACPExecution(t *testing.T) {
	var preset Spec
	for _, spec := range BuiltinPresets() {
		if spec.ID == "dsh" {
			preset = spec
			break
		}
	}
	if preset.Source != "builtin" || preset.Executable != "dsh" || preset.discover == nil ||
		!slices.Equal(preset.Args, []string{"--profile", "acp"}) || !slices.Equal(preset.VersionArgs, []string{"--version"}) {
		t.Fatalf("unexpected DSH preset: %+v", preset)
	}

	fake := fakeDriver(t, "mcp-resume", false)
	preset.Executable, preset.Args = fake.spec.Executable, fake.spec.Args
	spec := mcpRunSpec()
	spec.NativeSessionHandle = "retained"
	spec.ReasoningEffort = "low"
	session, err := New(preset).OpenSession(t.Context(), spi.OpenRequest{ResolvedWorkdir: t.TempDir(), Spec: spec, Host: &captureHost{}})
	if err != nil {
		t.Fatal(err)
	}
	s := session.(*acpSession)
	t.Cleanup(func() { s.Close(t.Context(), true) })
	records := &recordReader{t: t, events: s.Events(), streamID: s.StreamID()}
	records.text("resumed:retained")
	if caps := records.control(opened).GetCapabilities(); !caps.GetSupportsResume() || !caps.GetSupportsMcpHttp() {
		t.Fatalf("DSH dropped advertised capabilities: %v", caps)
	}

	send(t, s, t.Context(), "turn1", "first", whenIdle, pb.DeliveryStatus_DELIVERY_STATUS_STARTED)
	records.text("prompt:first")
	records.control(turnEnded)
	send(t, s, t.Context(), "turn2", "hold", whenIdle, pb.DeliveryStatus_DELIVERY_STATUS_STARTED)
	records.text("prompt:hold")
	send(t, s, t.Context(), "turn3", "next", interrupt, pb.DeliveryStatus_DELIVERY_STATUS_INTERRUPTED_AND_STARTED)
	records.text("prompt:next")
	records.control(turnEnded)
	assertClose(t, s, records)

	spec.ReasoningEffort = "invalid"
	bad, err := New(preset).OpenSession(t.Context(), spi.OpenRequest{ResolvedWorkdir: t.TempDir(), Spec: spec})
	if bad != nil || err == nil || !strings.Contains(err.Error(), "FAILURE_CODE_UNSUPPORTED_OPTION") {
		t.Fatalf("unsupported DSH effort accepted: %v, %v", bad, err)
	}
}

func TestOpenCodeV2Discovery(t *testing.T) {
	const verified = "fixture/model"
	for _, tc := range []struct {
		name, auth, config, want string
		configured               bool
	}{
		{"configured and catalogued", `[{"id":"one","connections":[{"type":"credential","id":"fixture-secret","label":"fixture-secret"}]}]`,
			`[{"type":"document","info":{"model":"fixture/model"}},{"type":"directory"}]`, verified, true},
		{"integrations alone", `[{"id":"one","connections":[]},{"id":"two","connections":[{"type":"help","id":"other"}]}]`,
			`[{"type":"document","info":{"providers":{}}},{"type":"directory"}]`, "", false},
		{"conflicting sources", `[]`, `[{"type":"document","info":{"model":"fixture/model"}},{"type":"document","info":{"model":"other/model"}}]`, "", false},
		{"unlisted model", `[]`, `[{"type":"document","info":{"model":"unknown/model"}}]`, "", false},
		{"unreadable source", `[]`, `[{"type":"document","info":{"model":"fixture/model"}},{"type":"document","path":"ignored"}]`, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result := discoverOpenCode(func(args ...string) nativeReply {
				switch strings.Join(args, " ") {
				case "--standalone auth list --format json":
					return nativeReply{raw: []byte(tc.auth)}
				case "--standalone models":
					return nativeReply{raw: []byte("fixture/model\nother/model\nfixture/model\n")}
				case "--standalone debug config":
					return nativeReply{raw: []byte(tc.config)}
				default:
					t.Fatalf("unexpected V2 discovery command %v", args)
					return nativeReply{}
				}
			}, true)
			desc := &pb.RuntimeDescriptor{AuthState: pb.RuntimeAuthState_RUNTIME_AUTH_STATE_UNKNOWN}
			result.apply(desc)
			if len(desc.GetModels()) != 2 || desc.GetDefaultModel() != tc.want ||
				result.credentialsConfigured != tc.configured || desc.GetAuthenticated() ||
				strings.Contains(desc.String(), "fixture-secret") {
				t.Fatalf("unexpected V2 discovery: %v", desc)
			}
		})
	}
}

func TestKimiCredentialConfigurationDoesNotConfirmServiceAuth(t *testing.T) {
	for _, tc := range []struct {
		name, fields string
		configured   bool
	}{
		{"key", `"apiKey":"fixture-secret"`, true},
		{"oauth", `"oauth":{"storage":"file","key":"fixture-secret"}`, true},
		{"environment reference", `"apiKeyEnv":"FIXTURE_API_KEY"`, true},
		{"provider environment", `"env":{"KIMI_API_KEY":"fixture-secret"}`, true},
		{"endpoint only", `"baseUrl":"https://fixture.invalid"`, false},
		{"empty oauth", `"oauth":{}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := `{"default_model":"selected","models":{"selected":{"provider":"p","model":"m"}},"providers":{"p":{` + tc.fields + `}}}`
			responses := fixtureNativeProbe(map[string]string{"provider list --json": raw})
			result := discoverKimi(responses, false)
			for _, state := range []pb.RuntimeAuthState{
				pb.RuntimeAuthState_RUNTIME_AUTH_STATE_UNKNOWN,
				pb.RuntimeAuthState_RUNTIME_AUTH_STATE_AUTHENTICATED,
				pb.RuntimeAuthState_RUNTIME_AUTH_STATE_UNAUTHENTICATED,
			} {
				ready := state == pb.RuntimeAuthState_RUNTIME_AUTH_STATE_AUTHENTICATED
				desc := &pb.RuntimeDescriptor{AuthState: state, Authenticated: ready}
				result.apply(desc)
				if desc.GetAuthState() != state || result.credentialsConfigured != tc.configured ||
					desc.GetAuthenticated() != ready || strings.Contains(desc.String(), "fixture-secret") ||
					strings.Contains(desc.String(), "FIXTURE_API_KEY") {
					t.Fatalf("unexpected Kimi readiness: %v", desc)
				}
			}
		})
	}
}
