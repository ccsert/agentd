package pi

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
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

func TestPiProviderAndSkills(t *testing.T) {
	for _, scenario := range []string{"provider", "provider-rejected"} {
		t.Run(scenario, func(t *testing.T) {
			d := fakeDriver(t, scenario)
			home, workdir := t.TempDir(), t.TempDir()
			scratch := filepath.Join(t.TempDir(), "scratch")
			store := filepath.Join(t.TempDir(), "session-store")
			sessionDir := filepath.Join(store, "pi")
			t.Setenv("AGENTD_TEST_PI_SESSION_DIR", sessionDir)
			hostConfig := filepath.Join(home, "models.json")
			if err := os.WriteFile(hostConfig, []byte("host config"), 0600); err != nil {
				t.Fatal(err)
			}
			t.Setenv("PI_CODING_AGENT_DIR", home)
			skills, err := spi.MaterializeSkills([]*pb.SkillSpec{
				{Name: "review", Content: "# Review"}, {Name: "inspect", Content: "# Inspect"},
			}, nil)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = skills.Cleanup() })
			t.Setenv("AGENTD_TEST_PI_REVIEW", skills.Skills[0].Dir)
			t.Setenv("AGENTD_TEST_PI_INSPECT", skills.Skills[1].Dir)
			model := "zcode/GLM-5.3-Flash"
			if scenario == "provider-rejected" {
				model = "fixture/" + model
			}
			spec := &pb.RunSpec{Model: model, ModelProvider: &pb.ModelProviderConfig{
				ProviderId: "fixture", BaseUrl: "http://localhost:3425/v1", ApiKey: "provider-secret",
				WireApi: pb.ModelWireAPI_MODEL_WIRE_API_OPENAI_RESPONSES, Headers: map[string]string{"X-Key": "!literal$VALUE"},
			}}
			original := proto.CloneOf(spec)
			host := &providerHost{}
			s, err := d.OpenSession(t.Context(), spi.OpenRequest{
				Spec: spec, ResolvedWorkdir: workdir, Host: host, Skills: skills, ScratchDir: scratch, SessionStoreDir: store,
			})
			if scenario == "provider" {
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { s.Close(context.Background(), true) })
			} else if err == nil || s != nil || !strings.Contains(err.Error(), "fixture open rejected") {
				t.Fatalf("session = %v, error = %v", s, err)
			}
			data, err := os.ReadFile(filepath.Join(workdir, "provider-dir"))
			if err != nil {
				t.Fatal(err)
			}
			dir := string(data)
			root := filepath.Join(scratch, "runtime-cfg")
			if filepath.Dir(dir) != root || !strings.HasPrefix(filepath.Base(dir), "agentd-pi-cfg-") {
				t.Fatalf("unexpected provider directory %q", dir)
			}
			info, err := os.Stat(root)
			if err != nil || runtime.GOOS != "windows" && info.Mode().Perm() != 0700 {
				t.Fatalf("provider config root permissions: %v, %v", info, err)
			}
			if s != nil {
				handle := s.NativeSessionHandle()
				if handle != filepath.Join(sessionDir, "native.jsonl") {
					t.Fatalf("native session handle: %q", handle)
				}
				s.Close(t.Context(), true)
				if data, err := os.ReadFile(handle); err != nil || string(data) != "{}\n" {
					t.Fatalf("persistent Pi session after Close: %q, %v", data, err)
				}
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
			if !proto.Equal(spec, original) || !slices.Contains(host.secrets, "provider-secret") || !slices.Contains(host.secrets, "!literal$VALUE") {
				t.Fatal("run spec changed or provider secrets were not registered")
			}
		})
	}
}

func checkPiProvider(t *testing.T, args []string) {
	t.Helper()
	sessionDir := os.Getenv("AGENTD_TEST_PI_SESSION_DIR")
	want := []string{"--mode", "rpc", "--session-dir", sessionDir, "--provider", "fixture", "--skill", os.Getenv("AGENTD_TEST_PI_REVIEW"),
		"--skill", os.Getenv("AGENTD_TEST_PI_INSPECT"), "--model", "zcode/GLM-5.3-Flash"}
	if !slices.Equal(args, want) {
		t.Fatalf("unexpected Pi arguments: %q", args)
	}
	dir := os.Getenv("PI_CODING_AGENT_DIR")
	path := filepath.Join(dir, "models.json")
	data, err := os.ReadFile(path)
	var config struct {
		Providers map[string]providerConfig `json:"providers"`
	}
	if err != nil || json.Unmarshal(data, &config) != nil {
		t.Fatalf("invalid Pi config: %s, %v", data, err)
	}
	p := config.Providers["fixture"]
	if len(config.Providers) != 1 || p.BaseURL != "http://localhost:3425/v1" || p.APIKey != "${AGENTD_PI_API_KEY}" ||
		p.API != "openai-responses" || p.Headers["X-Key"] != "${AGENTD_PI_HEADER_1}" ||
		os.Getenv("AGENTD_PI_API_KEY") != "provider-secret" || os.Getenv("AGENTD_PI_HEADER_1") != "!literal$VALUE" ||
		strings.Contains(string(data), "provider-secret") || strings.Contains(string(data), "!literal$VALUE") ||
		!slices.Equal(p.Models, []modelConfig{{ID: "zcode/GLM-5.3-Flash"}}) {
		t.Fatalf("unexpected Pi provider config: %+v", p)
	}
	for path, mode := range map[string]os.FileMode{dir: 0700, path: 0600, sessionDir: 0700} {
		info, err := os.Stat(path)
		if err != nil || runtime.GOOS != "windows" && info.Mode().Perm() != mode {
			t.Fatalf("%s permissions: %v, %v", path, info, err)
		}
	}
	if err := os.WriteFile("provider-dir", []byte(dir), 0600); err != nil {
		t.Fatal(err)
	}
}

func TestPiProviderWithoutAPIKey(t *testing.T) {
	provider, err := configureProvider(spi.OpenRequest{ScratchDir: t.TempDir(), Spec: &pb.RunSpec{
		ModelProvider: &pb.ModelProviderConfig{BaseUrl: "http://localhost:8080/v1"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(provider.dir, "models.json"))
	if err != nil || !strings.Contains(string(data), "${AGENTD_PI_API_KEY}") || strings.Contains(string(data), "agentd-no-auth") ||
		!slices.Contains(provider.env, "AGENTD_PI_API_KEY=agentd-no-auth") {
		t.Fatalf("unexpected no-auth provider config: %s, %v", data, err)
	}
}
