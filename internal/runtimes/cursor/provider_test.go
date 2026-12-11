package cursor

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
)

type providerHost struct{ secrets []string }

func (h *providerHost) RegisterSecret(s string)               { h.secrets = append(h.secrets, s) }
func (*providerHost) PublishEvent(context.Context, spi.Event) {}

func TestCursorProviderAndSkills(t *testing.T) {
	for _, wire := range []pb.ModelWireAPI{pb.ModelWireAPI_MODEL_WIRE_API_OPENAI_RESPONSES, pb.ModelWireAPI_MODEL_WIRE_API_ANTHROPIC_MESSAGES} {
		t.Run(wire.String(), func(t *testing.T) {
			d := fakeDriver(t)
			t.Setenv("AGENTD_TEST_CURSOR_PROVIDER", wire.String())
			t.Setenv("OPENAI_BASE_URL", "http://ignored.invalid")
			t.Setenv("ANTHROPIC_API_KEY", "ambient-key")
			home := t.TempDir()
			config := filepath.Join(home, "cli-config.json")
			if err := os.WriteFile(config, []byte("host config"), 0600); err != nil {
				t.Fatal(err)
			}
			t.Setenv("CURSOR_CONFIG_DIR", home)
			skills, err := spi.MaterializeSkills([]*pb.SkillSpec{{Name: "review", Content: "# Review"}}, nil)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = skills.Cleanup() })
			t.Setenv("AGENTD_TEST_CURSOR_PROMPT", "base\n\n"+skills.PromptSection()+"\n\nfirst")
			spec := &pb.RunSpec{SystemInstructions: "base", ModelProvider: &pb.ModelProviderConfig{
				BaseUrl: "http://localhost:3425/v1/", ApiKey: "provider-secret", WireApi: wire,
			}}
			original := proto.CloneOf(spec)
			host := &providerHost{}
			s, err := d.OpenSession(t.Context(), spi.OpenRequest{Spec: spec, ResolvedWorkdir: t.TempDir(), Host: host, Skills: skills})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { s.Close(context.Background(), true) })
			for _, prompt := range []string{"first", "replacement"} {
				deliver(t, s, prompt, pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE, pb.DeliveryStatus_DELIVERY_STATUS_STARTED)
				var input string
				for _, rec := range through(t, s, endedKind) {
					if rec.GetSemanticEvent().GetKind() == pb.SemanticEventKind_SEMANTIC_EVENT_KIND_USER_INPUT {
						input = rec.GetSemanticEvent().GetText()
					}
					if event := rec.GetControlEvent(); event.GetFailure() != nil {
						t.Fatal(event.GetFailure())
					}
				}
				if input != prompt {
					t.Fatalf("recorded user input = %q, want %q", input, prompt)
				}
			}
			s.Close(t.Context(), true)
			if data, err := os.ReadFile(config); err != nil || string(data) != "host config" {
				t.Fatalf("host config was changed: %v", err)
			}
			if _, err := os.Stat(skills.Skills[0].SkillFile); err != nil {
				t.Fatal(err)
			}
			if !proto.Equal(spec, original) || !slices.Contains(host.secrets, "provider-secret") {
				t.Fatal("run spec changed or provider secrets were not registered")
			}
		})
	}
}

func TestCursorRejectsProviderHeaders(t *testing.T) {
	s, err := fakeDriver(t).OpenSession(t.Context(), spi.OpenRequest{
		Spec: &pb.RunSpec{ModelProvider: &pb.ModelProviderConfig{
			BaseUrl: "http://localhost:3425/v1", Headers: map[string]string{"X-Key": "header-secret"},
		}},
	})
	if s != nil || err == nil || !strings.Contains(err.Error(), "FAILURE_CODE_UNSUPPORTED_OPTION: The agentd Cursor print driver does not accept model_provider.headers") {
		t.Fatalf("open = %v, %v", s, err)
	}
}

func checkCursorProvider(wire, prompt string, args []string) bool {
	if strings.Contains(strings.Join(args, " "), "provider-secret") {
		return false
	}
	if prompt != os.Getenv("AGENTD_TEST_CURSOR_PROMPT") && prompt != "replacement" {
		return false
	}
	if wire == pb.ModelWireAPI_MODEL_WIRE_API_ANTHROPIC_MESSAGES.String() {
		return os.Getenv("ANTHROPIC_BASE_URL") == "http://localhost:3425" &&
			os.Getenv("ANTHROPIC_API_KEY") == "provider-secret" && os.Getenv("ANTHROPIC_AUTH_TOKEN") == "provider-secret"
	}
	return os.Getenv("OPENAI_BASE_URL") == "http://localhost:3425/v1/" && os.Getenv("OPENAI_API_KEY") == "provider-secret"
}

func TestCursorDeclaresPrintDriverLimitsAndUsesExplicitExecutable(t *testing.T) {
	d := New("")
	if d.executable != "cursor-agent" {
		t.Fatalf("default executable = %q", d.executable)
	}
	refused := capabilities().GetRefusedOptions()
	for key, option := range map[string]string{
		"mcp_servers":                "mcp_servers",
		"mcp_allowed_tools":          "mcp_servers.allowed_tools",
		"user_questions_mode_host":   "user_questions_mode=host",
		"user_configuration_exclude": "user_configuration_mode=exclude",
		"fork_session":               "fork_session",
		"image_input":                "image_input",
		"reasoning_effort":           "reasoning_effort",
		"model_provider_headers":     "model_provider.headers",
	} {
		if refused[key] != "The agentd Cursor print driver does not accept "+option {
			t.Fatalf("refusal for %q = %q", key, refused[key])
		}
	}
}
