package codex

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
)

func TestCodexProviderAndSkills(t *testing.T) {
	for _, scenario := range []string{"provider", "provider-rejected"} {
		t.Run(scenario, func(t *testing.T) {
			d := fakeDriver(t, scenario)
			home, workdir := t.TempDir(), t.TempDir()
			scratch := filepath.Join(t.TempDir(), "scratch")
			hostConfig := filepath.Join(home, "config.toml")
			if err := os.WriteFile(hostConfig, []byte("host config"), 0600); err != nil {
				t.Fatal(err)
			}
			t.Setenv("CODEX_HOME", home)
			t.Setenv("AGENTD_MODEL_API_KEY", "ambient")
			skills, err := spi.MaterializeSkills([]*pb.SkillSpec{{Name: "review", Description: "Check changes", Content: "# Review"}}, nil)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = skills.Cleanup() })
			t.Setenv("AGENTD_TEST_CODEX_SKILL", skills.PromptSection())
			spec := &pb.RunSpec{Model: "zcode/GLM-5.3-Flash", SystemInstructions: "base", ModelProvider: &pb.ModelProviderConfig{
				ProviderId: "fixture", BaseUrl: " http://localhost:3425/v1 ", ApiKey: "provider-secret",
				Headers: map[string]string{"X-Key": "quote\"\\\nsecret", "A-Header": "other-secret"},
			}}
			original := proto.CloneOf(spec)
			host := &testHost{}
			s, err := d.OpenSession(t.Context(), spi.OpenRequest{Spec: spec, ResolvedWorkdir: workdir, Host: host, Skills: skills, ScratchDir: scratch})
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
			if filepath.Dir(dir) != root || !strings.HasPrefix(filepath.Base(dir), "agentd-codex-cfg-") {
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
			if !proto.Equal(spec, original) || !host.registered("provider-secret") || !host.registered("quote\"\\\nsecret") || !host.registered("other-secret") {
				t.Fatal("run spec changed or provider secrets were not registered")
			}
		})
	}
}

func checkCodexProvider(t *testing.T, p threadParams) {
	t.Helper()
	dir := os.Getenv("CODEX_HOME")
	config := filepath.Join(dir, "config.toml")
	data, err := os.ReadFile(config)
	want := `model_provider = "fixture"

[model_providers.fixture]
name = "fixture"
base_url = "http://localhost:3425/v1"
env_key = "AGENTD_MODEL_API_KEY"
wire_api = "responses"
requires_openai_auth = false
supports_websockets = false

[model_providers.fixture.http_headers]
"A-Header" = "other-secret"
"X-Key" = "quote\"\\\nsecret"
`
	if err != nil || string(data) != want || os.Getenv("AGENTD_MODEL_API_KEY") != "provider-secret" {
		t.Fatalf("unexpected Codex config: %q, %v", data, err)
	}
	for path, mode := range map[string]os.FileMode{dir: 0700, config: 0600} {
		info, err := os.Stat(path)
		if err != nil || runtime.GOOS != "windows" && info.Mode().Perm() != mode {
			t.Fatalf("%s permissions: %v, %v", path, info, err)
		}
	}
	if p.Model != "zcode/GLM-5.3-Flash" || p.BaseInstructions != "base\n\n"+os.Getenv("AGENTD_TEST_CODEX_SKILL") {
		t.Fatalf("unexpected Codex model or instructions: %+v", p)
	}
	if err := os.WriteFile("provider-dir", []byte(dir), 0600); err != nil {
		t.Fatal(err)
	}
}

func TestCodexProviderValidation(t *testing.T) {
	for _, mp := range []*pb.ModelProviderConfig{
		{ProviderId: "invalid.id", BaseUrl: "http://localhost"},
		{BaseUrl: "http://localhost", WireApi: pb.ModelWireAPI_MODEL_WIRE_API_ANTHROPIC_MESSAGES},
	} {
		s, err := fakeDriver(t, "provider").OpenSession(t.Context(), spi.OpenRequest{Spec: &pb.RunSpec{ModelProvider: mp}})
		if s != nil || err == nil || !strings.Contains(err.Error(), "UNSUPPORTED_OPTION") {
			t.Fatalf("session = %v, error = %v", s, err)
		}
	}
	params := threadParams{Model: "agentd_provider/zcode/GLM-5.3-Flash"}
	req := spi.OpenRequest{Spec: &pb.RunSpec{ModelProvider: &pb.ModelProviderConfig{
		BaseUrl: "http://localhost", WireApi: pb.ModelWireAPI_MODEL_WIRE_API_OPENAI_CHAT,
	}}}
	_, err := configureProvider(req, &params)
	if err == nil || !strings.Contains(err.Error(), "UNSUPPORTED_OPTION") || !strings.Contains(err.Error(), "OPENAI_RESPONSES") {
		t.Fatalf("Chat config should be refused: %v", err)
	}
}

func TestCodexProviderPersistentSessions(t *testing.T) {
	d := fakeDriver(t, "persistent")
	store, workdir := t.TempDir(), t.TempDir()
	home := filepath.Join(store, "codex")
	t.Setenv("AGENTD_TEST_CODEX_HOME", home)
	t.Setenv("CODEX_HOME", t.TempDir())
	spec := &pb.RunSpec{Model: "fixture/example-model", ModelProvider: &pb.ModelProviderConfig{
		ProviderId: "fixture", BaseUrl: "https://gateway.invalid/v1", ApiKey: "provider-secret",
		Headers: map[string]string{"X.Custom": "header-secret"},
	}}
	req := spi.OpenRequest{Spec: spec, ResolvedWorkdir: workdir, SessionStoreDir: store}
	open := func(want string) {
		t.Helper()
		s, err := d.OpenSession(t.Context(), req)
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close(context.Background(), true)
		if got := s.NativeSessionHandle(); got != managedHandlePrefix+want {
			t.Fatalf("handle = %q, want %q", got, want)
		}
	}
	open("root")
	if _, err := os.Stat(filepath.Join(home, "config.toml")); !os.IsNotExist(err) {
		t.Fatalf("persistent config.toml: %v", err)
	}
	if info, err := os.Stat(home); err != nil || runtime.GOOS != "windows" && info.Mode().Perm() != 0o700 {
		t.Fatalf("persistent Codex home: %v, %v", info, err)
	}
	spec.NativeSessionHandle = managedHandlePrefix + "root"
	// Create a fresh driver as after a daemon restart.
	reopened := NewWithSessionStore(d.executable, store)
	reopened.prefixArgs = d.prefixArgs
	d = reopened
	req.SessionStoreDir = ""
	open("root")
	spec.ForkSession = true
	open("forked")
	items, _, err := d.ListSessions(t.Context(), workdir, 10, "")
	if err != nil || len(items) != 1 || items[0].GetNativeSessionHandle() != managedHandlePrefix+"root" {
		t.Fatalf("persisted sessions: %v, %v", items, err)
	}
}

func TestCodexDefaultProviderPreservesHostCodexHome(t *testing.T) {
	store, home := t.TempDir(), t.TempDir()
	t.Setenv("CODEX_HOME", home)
	t.Setenv("CODEX_SQLITE_HOME", "")
	var params threadParams
	launch, err := configureProvider(spi.OpenRequest{
		Spec: &pb.RunSpec{RuntimeId: "codex"}, SessionStoreDir: store,
	}, &params)
	if err != nil || launch.tempDir != "" || len(launch.args) != 0 || len(launch.env) != 1 ||
		launch.env[0] != "CODEX_HOME="+home || launch.managed {
		t.Fatalf("unexpected native launch: %+v, %v", launch, err)
	}
}

func TestCodexCustomProviderResumeRequiresPersistentHome(t *testing.T) {
	s, err := fakeDriver(t, "provider").OpenSession(t.Context(), spi.OpenRequest{Spec: &pb.RunSpec{
		NativeSessionHandle: "existing", ModelProvider: &pb.ModelProviderConfig{BaseUrl: "https://gateway.invalid/v1"},
	}})
	if s != nil || err == nil || !strings.Contains(err.Error(), "FAILURE_CODE_UNSUPPORTED_OPTION") {
		t.Fatalf("resume with no persistent home = %v, %v", s, err)
	}
}

func (s *fakeServer) persistentSession(msg rpcMessage) {
	s.t.Helper()
	home := os.Getenv("CODEX_HOME")
	if home != os.Getenv("AGENTD_TEST_CODEX_HOME") && msg.Method == "thread/list" {
		s.reply(msg.ID, map[string]any{"data": []any{}})
		return
	}
	if home != os.Getenv("AGENTD_TEST_CODEX_HOME") {
		s.t.Fatalf("unexpected Codex home %q", home)
	}
	marker := filepath.Join(home, "native-thread")
	if msg.Method == "thread/list" {
		var params struct{ ModelProviders, SourceKinds []string }
		if err := json.Unmarshal(msg.Params, &params); err != nil || params.ModelProviders == nil || len(params.ModelProviders) != 0 {
			s.t.Fatalf("listing must include all model providers: %s", msg.Params)
		}
		if len(params.SourceKinds) > 0 {
			s.reply(msg.ID, map[string]any{"data": []any{}})
			return
		}
		if _, err := os.Stat(marker); err != nil {
			s.t.Fatal(err)
		}
		s.reply(msg.ID, map[string]any{"data": []map[string]string{{"id": "root"}}})
		return
	}
	var params threadParams
	if err := json.Unmarshal(msg.Params, &params); err != nil || params.Model != "example-model" || params.ModelProvider != "fixture" {
		s.t.Fatalf("unexpected model config: %s", msg.Params)
	}
	args := strings.Join(os.Args, " ")
	for _, wanted := range []string{
		`model_provider="fixture"`, `model_providers.fixture.base_url="https://gateway.invalid/v1"`,
		`env_key="AGENTD_MODEL_API_KEY"`, `model_providers.fixture.supports_websockets=false`, `env_http_headers={"X.Custom" = "AGENTD_MODEL_HEADER_0"}`,
	} {
		if !strings.Contains(args, wanted) {
			s.t.Fatalf("missing Codex config override %q", wanted)
		}
	}
	if strings.Contains(args, "provider-secret") || strings.Contains(args, "header-secret") ||
		os.Getenv("AGENTD_MODEL_API_KEY") != "provider-secret" || os.Getenv("AGENTD_MODEL_HEADER_0") != "header-secret" {
		s.t.Fatal("provider credentials must be supplied via environment only")
	}
	id := "root"
	if msg.Method == "thread/start" {
		if err := os.WriteFile(marker, []byte(id), 0o600); err != nil {
			s.t.Fatal(err)
		}
	} else {
		if data, err := os.ReadFile(marker); err != nil || string(data) != params.ThreadID {
			s.t.Fatalf("persistent native thread unavailable: %q, %v", data, err)
		}
		if msg.Method == "thread/fork" {
			id = "forked"
		}
	}
	s.reply(msg.ID, map[string]any{"thread": map[string]string{"id": id}})
}
