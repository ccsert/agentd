package acp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	acpsdk "github.com/coder/acp-go-sdk"
	"google.golang.org/protobuf/proto"
)

func TestOpenCodeProviderAndSkills(t *testing.T) {
	for _, scenario := range []string{"provider", "provider-legacy", "provider-rejected"} {
		t.Run(scenario, func(t *testing.T) {
			d := fakeDriver(t, scenario, false)
			d.spec.ID = "opencode"
			home, workdir := t.TempDir(), t.TempDir()
			scratch := filepath.Join(t.TempDir(), "scratch")
			hostConfig := filepath.Join(home, "opencode.json")
			if err := os.WriteFile(hostConfig, []byte("host config"), 0600); err != nil {
				t.Fatal(err)
			}
			t.Setenv("XDG_CONFIG_HOME", home)
			t.Setenv("OPENCODE_CONFIG", hostConfig)
			t.Setenv("OPENAI_API_KEY", "ambient-key")
			skills, err := spi.MaterializeSkills([]*pb.SkillSpec{{Name: "review", Content: "# Review"}}, nil)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = skills.Cleanup() })
			t.Setenv("AGENTD_TEST_ACP_INSTRUCTIONS", "base\n\n"+skills.PromptSection())
			spec := &pb.RunSpec{
				Prompt: "first", SystemInstructions: "base", Model: "zcode/GLM-5.3-Flash",
				ModelProvider: &pb.ModelProviderConfig{
					ProviderId: "fixture", BaseUrl: " http://localhost:3425/v1 ", ApiKey: "provider-secret",
					Headers: map[string]string{"X-Key": "header-secret"},
				},
			}
			if scenario == "provider-legacy" {
				spec.Model = "fixture/" + spec.Model
			}
			original := proto.CloneOf(spec)
			host := &captureHost{}
			s, err := d.OpenSession(t.Context(), spi.OpenRequest{Spec: spec, ResolvedWorkdir: workdir, Host: host, Skills: skills, ScratchDir: scratch})
			if scenario != "provider-rejected" {
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() {
					s.Close(context.Background(), true)
					for range s.Events() {
					}
				})
				records := &recordReader{t: t, events: s.Events(), streamID: s.StreamID()}
				input := records.waitFor(func(r *pb.RecordEnvelope) bool {
					return r.GetSemanticEvent().GetKind() == pb.SemanticEventKind_SEMANTIC_EVENT_KIND_USER_INPUT
				})
				if input.GetSemanticEvent().GetText() != "first" {
					t.Fatalf("unexpected user input: %v", input.GetSemanticEvent())
				}
				ended := records.control(pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED)
				if ended.GetFailure() != nil {
					t.Fatal(ended.GetFailure())
				}
			} else if err == nil || s != nil || !strings.Contains(err.Error(), "select OpenCode provider model") {
				t.Fatalf("session = %v, error = %v", s, err)
			}
			data, err := os.ReadFile(filepath.Join(workdir, "provider-dir"))
			if err != nil {
				t.Fatal(err)
			}
			dir := string(data)
			root := filepath.Join(scratch, "runtime-cfg")
			if filepath.Dir(dir) != root || !strings.HasPrefix(filepath.Base(dir), "agentd-acp-cfg-") {
				t.Fatalf("unexpected provider directory %q", dir)
			}
			info, err := os.Stat(root)
			if err != nil || runtime.GOOS != "windows" && info.Mode().Perm() != 0700 {
				t.Fatalf("provider config root permissions: %v, %v", info, err)
			}
			if s != nil {
				s.Close(t.Context(), true)
			}
			if _, err := os.Stat(dir); !os.IsNotExist(err) {
				t.Fatalf("provider directory survived shutdown: %v", err)
			}
			if data, err := os.ReadFile(hostConfig); err != nil || string(data) != "host config" {
				t.Fatalf("host config was changed: %v", err)
			}
			if _, err := os.Stat(skills.Skills[0].SkillFile); err != nil {
				t.Fatal(err)
			}
			if !proto.Equal(spec, original) || !slices.Contains(host.secrets, "provider-secret") || !slices.Contains(host.secrets, "header-secret") {
				t.Fatal("run spec changed or provider secrets were not registered")
			}
		})
	}
}

func checkOpenCodeProvider(cwd string) error {
	dir := os.Getenv("XDG_CONFIG_HOME")
	path := filepath.Join(dir, "opencode", "opencode.json")
	data, err := os.ReadFile(path)
	var config struct {
		Schema   string                      `json:"$schema"`
		Provider map[string]openCodeProvider `json:"provider"`
		Model    string                      `json:"model"`
	}
	if err != nil {
		return err
	}
	if err := json.Unmarshal(data, &config); err != nil {
		return fmt.Errorf("invalid OpenCode config: %w", err)
	}
	p := config.Provider["fixture"]
	if config.Schema != "https://opencode.ai/config.json" || config.Model != "fixture/zcode/GLM-5.3-Flash" ||
		len(config.Provider) != 1 || p.Name != "fixture" || p.NPM != "@ai-sdk/openai-compatible" ||
		p.Models["zcode/GLM-5.3-Flash"].Name != "zcode/GLM-5.3-Flash" ||
		p.Options.BaseURL != "http://localhost:3425/v1" || p.Options.APIKey != "{env:AGENTD_OPENCODE_API_KEY}" ||
		p.Options.Headers["X-Key"] != "{env:AGENTD_OPENCODE_HEADER_1}" || os.Getenv("OPENCODE_CONFIG") != path ||
		os.Getenv("AGENTD_OPENCODE_API_KEY") != "provider-secret" || os.Getenv("AGENTD_OPENCODE_HEADER_1") != "header-secret" ||
		strings.Contains(string(data), "provider-secret") || strings.Contains(string(data), "header-secret") ||
		os.Getenv("OPENCODE_CONFIG_CONTENT") != string(data) ||
		os.Getenv("OPENAI_API_KEY") != "provider-secret" || os.Getenv("OPENAI_BASE_URL") != "http://localhost:3425/v1" {
		return errors.New("unexpected OpenCode config or provider environment")
	}
	for path, mode := range map[string]os.FileMode{dir: 0700, filepath.Dir(path): 0700, path: 0600} {
		info, err := os.Stat(path)
		if err != nil || runtime.GOOS != "windows" && info.Mode().Perm() != mode {
			return fmt.Errorf("%s permissions: %v, %v", path, info, err)
		}
	}
	return os.WriteFile(filepath.Join(cwd, "provider-dir"), []byte(dir), 0600)
}

func (a *fakeAgent) SetSessionConfigOption(_ context.Context, req acpsdk.SetSessionConfigOptionRequest) (acpsdk.SetSessionConfigOptionResponse, error) {
	p := req.ValueId
	if strings.HasPrefix(a.scenario, "model-composite") {
		if p == nil || p.ConfigId != "agent-model" || p.SessionId != "root" || p.Value != "gemini-4-neon-high" {
			return acpsdk.SetSessionConfigOptionResponse{}, acpsdk.NewInvalidParams("wrong requested composite model")
		}
		effort := acpsdk.SessionConfigValueId("high")
		if a.scenario == "model-composite-mismatch" {
			effort = "low"
		}
		return acpsdk.SetSessionConfigOptionResponse{ConfigOptions: append(modelOptions("gemini-4-neon"), dshEffortOptions(effort)...)}, nil
	}
	if a.scenario == "mcp-resume" {
		if p == nil || p.ConfigId != "reasoning_effort" || p.SessionId != "retained" || p.Value != "low" {
			return acpsdk.SetSessionConfigOptionResponse{}, acpsdk.NewInvalidParams("wrong DSH effort")
		}
		return acpsdk.SetSessionConfigOptionResponse{ConfigOptions: dshEffortOptions(p.Value)}, nil
	}
	if a.scenario == "model-selected" || a.scenario == "model-rejected" {
		if p == nil || p.ConfigId != "agent-model" || p.SessionId != "root" || p.Value != "requested" {
			return acpsdk.SetSessionConfigOptionResponse{}, acpsdk.NewInvalidParams("wrong requested model")
		}
		if a.scenario == "model-rejected" {
			return acpsdk.SetSessionConfigOptionResponse{}, acpsdk.NewMethodNotFound("session/set_config_option")
		}
		return acpsdk.SetSessionConfigOptionResponse{ConfigOptions: modelOptions(p.Value)}, nil
	}
	if p == nil || p.ConfigId != "model" || p.SessionId != "root" || p.Value != "fixture/zcode/GLM-5.3-Flash" {
		return acpsdk.SetSessionConfigOptionResponse{}, acpsdk.NewInvalidParams("wrong provider model")
	}
	switch a.scenario {
	case "provider":
		return acpsdk.SetSessionConfigOptionResponse{ConfigOptions: []acpsdk.SessionConfigOption{}}, nil
	case "provider-rejected":
		return acpsdk.SetSessionConfigOptionResponse{}, acpsdk.NewInvalidParams("fixture rejects provider model")
	default:
		return acpsdk.SetSessionConfigOptionResponse{}, acpsdk.NewMethodNotFound("session/set_config_option")
	}
}

func TestGenericACPAnthropicEnvironment(t *testing.T) {
	d := New(Spec{ID: "generic"})
	host := &captureHost{}
	req := spi.OpenRequest{Host: host, Spec: &pb.RunSpec{ModelProvider: &pb.ModelProviderConfig{
		BaseUrl: "http://localhost:3425/v1/", ApiKey: "provider-secret", WireApi: pb.ModelWireAPI_MODEL_WIRE_API_ANTHROPIC_MESSAGES,
	}}}
	provider, err := d.configureProvider(req, "1.2.3")
	want := []string{"ANTHROPIC_BASE_URL=http://localhost:3425", "ANTHROPIC_API_KEY=provider-secret", "ANTHROPIC_AUTH_TOKEN=provider-secret"}
	if err != nil || provider.dir != "" || provider.model != "" || !slices.Equal(provider.env, want) ||
		!slices.Equal(host.secrets, []string{"provider-secret"}) {
		t.Fatalf("unexpected generic ACP provider setup: %+v, %v", provider, err)
	}
}

func TestGenericACPRejectsUnsupportedProviderOptions(t *testing.T) {
	d := fakeDriver(t, "generic", false)
	for _, mp := range []*pb.ModelProviderConfig{
		{BaseUrl: "http://localhost:3425/v1", Headers: map[string]string{"X-Key": "header-secret"}},
		{BaseUrl: "http://localhost:3425/v1", WireApi: pb.ModelWireAPI_MODEL_WIRE_API_OPENAI_RESPONSES},
	} {
		s, err := d.OpenSession(t.Context(), spi.OpenRequest{Spec: &pb.RunSpec{ModelProvider: mp}})
		if s != nil || err == nil || !strings.Contains(err.Error(), "FAILURE_CODE_UNSUPPORTED_OPTION") {
			t.Fatalf("open = %v, %v", s, err)
		}
	}
}

func TestOpenCodeModelWireMapping(t *testing.T) {
	d := New(Spec{ID: "opencode"})
	for wire, want := range map[pb.ModelWireAPI]string{
		pb.ModelWireAPI_MODEL_WIRE_API_UNSPECIFIED:        "@ai-sdk/openai-compatible",
		pb.ModelWireAPI_MODEL_WIRE_API_OPENAI_CHAT:        "@ai-sdk/openai-compatible",
		pb.ModelWireAPI_MODEL_WIRE_API_OPENAI_RESPONSES:   "@ai-sdk/openai",
		pb.ModelWireAPI_MODEL_WIRE_API_ANTHROPIC_MESSAGES: "@ai-sdk/anthropic",
	} {
		t.Run(wire.String(), func(t *testing.T) {
			provider, err := d.configureProvider(spi.OpenRequest{ScratchDir: t.TempDir(), Spec: &pb.RunSpec{
				ModelProvider: &pb.ModelProviderConfig{BaseUrl: "http://localhost:3425/v1", WireApi: wire},
			}}, "1.2.3")
			if err != nil {
				t.Fatal(err)
			}
			data, err := os.ReadFile(filepath.Join(provider.dir, "opencode", "opencode.json"))
			if err != nil || !strings.Contains(string(data), `"npm":"`+want+`"`) {
				t.Fatalf("OpenCode adapter = %s (%v), want %s", data, err, want)
			}
		})
	}
}

func TestOpenCodeProviderReferenceSafety(t *testing.T) {
	d := New(Spec{ID: "opencode"})
	key := `fixture-"\-{env:SECRET}-{file:fixture}`
	req := spi.OpenRequest{ScratchDir: t.TempDir(), Spec: &pb.RunSpec{Model: "model", ModelProvider: &pb.ModelProviderConfig{
		ProviderId: "fixture", BaseUrl: "http://localhost:8080/v1", ApiKey: key,
	}}}
	provider, err := d.configureProvider(req, "1.2.3")
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range provider.env {
		if name, value, _ := strings.Cut(entry, "="); name == "AGENTD_OPENCODE_API_KEY" {
			var decoded string
			if !literalOpenCodeValue(value) || json.Unmarshal([]byte(`"`+value+`"`), &decoded) != nil || decoded != key {
				t.Fatal("environment reference does not preserve the literal secret")
			}
		}
	}
	for _, bad := range []func(*pb.RunSpec){
		func(spec *pb.RunSpec) { spec.Model = "{env:MODEL}" },
		func(spec *pb.RunSpec) { spec.ModelProvider.BaseUrl = "http://{env:HOST}" },
		func(spec *pb.RunSpec) { spec.ModelProvider.ProviderId = "{env:PROVIDER}" },
		func(spec *pb.RunSpec) { spec.ModelProvider.Headers = map[string]string{"X-Test": "{file:fixture}"} },
		func(spec *pb.RunSpec) { spec.ModelProvider.Headers = map[string]string{"{env:HEADER}": "fixture"} },
	} {
		spec := proto.CloneOf(req.Spec)
		bad(spec)
		if _, err := d.configureProvider(spi.OpenRequest{Spec: spec, ScratchDir: req.ScratchDir}, "1.2.3"); err == nil {
			t.Fatal("provider input allowed OpenCode expansion")
		}
	}
}

func TestACPExplicitModelSelection(t *testing.T) {
	for _, scenario := range []string{"model-selected", "model-unsupported", "model-rejected"} {
		t.Run(scenario, func(t *testing.T) {
			d := fakeDriver(t, scenario, false)
			s, err := d.OpenSession(t.Context(), spi.OpenRequest{
				Spec: &pb.RunSpec{Model: "requested"}, ResolvedWorkdir: t.TempDir(),
			})
			if scenario == "model-selected" {
				if err != nil || s == nil {
					t.Fatalf("open with advertised selector = %v, %v", s, err)
				}
				s.Close(t.Context(), true)
				return
			}
			if s != nil || err == nil || !strings.Contains(err.Error(), "FAILURE_CODE_UNSUPPORTED_OPTION") {
				t.Fatalf("open = %v, %v", s, err)
			}
		})
	}
}

func TestACPCompositeModelSelection(t *testing.T) {
	for _, scenario := range []string{"model-composite", "model-composite-mismatch"} {
		t.Run(scenario, func(t *testing.T) {
			s, err := fakeDriver(t, scenario, false).OpenSession(t.Context(), spi.OpenRequest{
				Spec: &pb.RunSpec{Model: "gemini-4-neon-high"}, ResolvedWorkdir: t.TempDir(),
			})
			if scenario == "model-composite-mismatch" {
				if s != nil || err == nil || !strings.Contains(err.Error(), "FAILURE_CODE_UNSUPPORTED_OPTION") {
					t.Fatalf("open with mismatched thought level = %v, %v", s, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			s.Close(t.Context(), true)
		})
	}
}

func modelOptions(model acpsdk.SessionConfigValueId) []acpsdk.SessionConfigOption {
	category := acpsdk.SessionConfigOptionCategoryModel
	return []acpsdk.SessionConfigOption{{Select: &acpsdk.SessionConfigOptionSelect{
		Id: "agent-model", Name: "Agent model", Type: "select", Category: &category, CurrentValue: model,
		Options: acpsdk.SessionConfigSelectOptions{
			Ungrouped: &acpsdk.SessionConfigSelectOptionsUngrouped{{Value: "default", Name: "Default"}, {Value: "requested", Name: "Requested"}},
		},
	}}}
}

func dshEffortOptions(effort acpsdk.SessionConfigValueId) []acpsdk.SessionConfigOption {
	category := acpsdk.SessionConfigOptionCategoryThoughtLevel
	return []acpsdk.SessionConfigOption{{Select: &acpsdk.SessionConfigOptionSelect{
		Id: "reasoning_effort", Name: "Reasoning effort", Type: "select", Category: &category, CurrentValue: effort,
		Options: acpsdk.SessionConfigSelectOptions{
			Ungrouped: &acpsdk.SessionConfigSelectOptionsUngrouped{{Value: "low", Name: "Low"}, {Value: "high", Name: "High"}},
		},
	}}}
}

func TestOpenCodeV2ProviderConfig(t *testing.T) {
	for wire, want := range map[pb.ModelWireAPI]string{
		pb.ModelWireAPI_MODEL_WIRE_API_OPENAI_CHAT:        "@opencode/ai/providers/openai-compatible",
		pb.ModelWireAPI_MODEL_WIRE_API_OPENAI_RESPONSES:   "@opencode/ai/providers/openai-compatible/responses",
		pb.ModelWireAPI_MODEL_WIRE_API_ANTHROPIC_MESSAGES: "@opencode/ai/providers/anthropic",
	} {
		t.Run(wire.String(), func(t *testing.T) {
			d := New(Spec{ID: "opencode"})
			provider, err := d.configureProvider(spi.OpenRequest{ScratchDir: t.TempDir(), Spec: &pb.RunSpec{
				Model: "fixture/model", ModelProvider: &pb.ModelProviderConfig{
					BaseUrl: "http://127.0.0.1:1/v1", WireApi: wire, ProviderId: "fixture",
					ApiKey: "fixture-secret", Headers: map[string]string{"X-Fixture": "header-secret"},
				},
			}}, "opencode v2.5.1")
			if err != nil {
				t.Fatal(err)
			}
			data, err := os.ReadFile(filepath.Join(provider.dir, "opencode", "opencode.json"))
			if err != nil {
				t.Fatal(err)
			}
			var config struct {
				Old       json.RawMessage `json:"provider"`
				Model     string          `json:"model"`
				Providers map[string]struct {
					Package  string                   `json:"package"`
					Settings openCodeOptions          `json:"settings"`
					Headers  map[string]string        `json:"headers"`
					Models   map[string]openCodeModel `json:"models"`
				} `json:"providers"`
			}
			if err := json.Unmarshal(data, &config); err != nil {
				t.Fatal(err)
			}
			parsed := config.Providers["fixture"]
			if config.Model != "fixture/model" || config.Old != nil ||
				parsed.Package != want || parsed.Settings.BaseURL != "http://127.0.0.1:1/v1" ||
				parsed.Settings.APIKey != "{env:AGENTD_OPENCODE_API_KEY}" || len(parsed.Settings.Headers) != 0 ||
				parsed.Headers["X-Fixture"] != "{env:AGENTD_OPENCODE_HEADER_1}" || parsed.Models["model"].Name != "model" ||
				strings.Contains(string(data), "fixture-secret") || strings.Contains(string(data), "header-secret") {
				t.Fatal("invalid V2 provider settings or credential projection")
			}
		})
	}
}
