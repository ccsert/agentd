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
		p.Options.BaseURL != "http://localhost:3425/v1" || p.Options.APIKey != "provider-secret" ||
		p.Options.Headers["X-Key"] != "header-secret" || os.Getenv("OPENCODE_CONFIG") != path ||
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
		Headers: map[string]string{"X-Key": "header-secret"},
	}}}
	provider, err := d.configureProvider(req)
	want := []string{"ANTHROPIC_BASE_URL=http://localhost:3425", "ANTHROPIC_API_KEY=provider-secret", "ANTHROPIC_AUTH_TOKEN=provider-secret"}
	if err != nil || provider.dir != "" || provider.model != "" || !slices.Equal(provider.env, want) ||
		!slices.Equal(host.secrets, []string{"provider-secret", "header-secret"}) {
		t.Fatalf("unexpected generic ACP provider setup: %+v, %v", provider, err)
	}
}
