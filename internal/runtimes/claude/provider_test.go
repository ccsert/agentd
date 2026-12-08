package claude

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
)

func TestClaudeProviderAndSkills(t *testing.T) {
	home := t.TempDir()
	config := filepath.Join(home, "settings.json")
	if err := os.WriteFile(config, []byte("host config"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CLAUDE_CONFIG_DIR", home)
	t.Setenv("ANTHROPIC_AUTH_TOKEN", "ambient-token")
	t.Setenv("ANTHROPIC_CUSTOM_HEADERS", "ambient-headers")
	skills, err := spi.MaterializeSkills([]*pb.SkillSpec{{Name: "review", Content: "# Review"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = skills.Cleanup() })
	t.Setenv("AGENTD_TEST_CLAUDE_INSTRUCTIONS", "-base\n\n"+skills.PromptSection())
	d := New("claude")
	d.newCommand = func(ctx context.Context, _ string, args ...string) *exec.Cmd {
		cmd := exec.CommandContext(ctx, os.Args[0], append([]string{"-test.run=^TestClaudeFakeCLI$", "--"}, args...)...)
		cmd.Env = append(os.Environ(), "AGENTD_FAKE_CLAUDE=provider", "GORACE=atexit_sleep_ms=0")
		return cmd
	}
	spec := &pb.RunSpec{
		Prompt: "initial", SystemInstructions: "-base",
		Workspace: &pb.WorkspaceSpec{EnvVars: map[string]string{"ANTHROPIC_BASE_URL": "http://ignored.invalid"}},
		ModelProvider: &pb.ModelProviderConfig{
			BaseUrl: "  http://localhost:3425/v1/ ", ApiKey: "provider-secret",
			Headers: map[string]string{"X-Key": "header-secret", "A-Header": "other-secret"},
		},
	}
	original := proto.CloneOf(spec)
	host := &testHost{}
	s, err := d.OpenSession(t.Context(), spi.OpenRequest{Spec: spec, ResolvedWorkdir: t.TempDir(), Host: host, Skills: skills})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close(context.Background(), true) })
	for {
		rec := nextRecord(t, s.(*session))
		if event := rec.GetControlEvent(); event.GetKind() == pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED {
			if event.GetFailure() != nil {
				t.Fatal(event.GetFailure())
			}
			break
		}
	}
	s.Close(t.Context(), true)
	if data, err := os.ReadFile(config); err != nil || string(data) != "host config" {
		t.Fatalf("host config was changed: %v", err)
	}
	if _, err := os.Stat(skills.Skills[0].SkillFile); err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(spec, original) || !slices.Equal(host.secrets, []string{"provider-secret", "other-secret", "header-secret"}) {
		t.Fatal("run spec changed or provider secrets were not registered")
	}
}

func checkClaudeProvider(flags []string) bool {
	i := slices.IndexFunc(flags, func(arg string) bool { return strings.HasPrefix(arg, "--append-system-prompt=") })
	return i >= 0 && flags[i] == "--append-system-prompt="+os.Getenv("AGENTD_TEST_CLAUDE_INSTRUCTIONS") &&
		!strings.Contains(strings.Join(flags, " "), "provider-secret") &&
		os.Getenv("ANTHROPIC_BASE_URL") == "http://localhost:3425" &&
		os.Getenv("ANTHROPIC_API_KEY") == "provider-secret" &&
		os.Getenv("ANTHROPIC_AUTH_TOKEN") == "provider-secret" &&
		os.Getenv("CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC") == "1" &&
		os.Getenv("ANTHROPIC_CUSTOM_HEADERS") == "A-Header: other-secret\nX-Key: header-secret"
}

func TestClaudeRejectsOpenAIWireAPIs(t *testing.T) {
	for _, wire := range []pb.ModelWireAPI{pb.ModelWireAPI_MODEL_WIRE_API_OPENAI_CHAT, pb.ModelWireAPI_MODEL_WIRE_API_OPENAI_RESPONSES} {
		spec := &pb.RunSpec{ModelProvider: &pb.ModelProviderConfig{WireApi: wire, BaseUrl: "http://localhost"}}
		s, err := New("missing-claude").OpenSession(t.Context(), spi.OpenRequest{Spec: spec})
		if s != nil || err == nil || !strings.Contains(err.Error(), "UNSUPPORTED_OPTION") {
			t.Fatalf("wire = %v, session = %v, error = %v", wire, s, err)
		}
	}
}
