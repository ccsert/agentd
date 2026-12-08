package pluginmgr

import (
	"errors"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"agentd.dev/agentd/internal/credentials"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestTypedOptionsAndSecretProfileIsolation(t *testing.T) {
	cfg := testConfig(t)
	source := writeFixture(t, filepath.Join(t.TempDir(), testPlugin), "plugin body", 0o644)
	manifest := writeFixture(t, filepath.Join(t.TempDir(), packageManifestName), manifestContent("1.0", `  optionSchemas:
    - key: flag
      type: bool
      defaultValue: "false"
    - key: count
      type: int
      required: true
    - key: mode
      type: enum
      allowedValues: ["fast", "safe"]
    - key: token
      type: string
      secret: true
      required: true
`), 0o600)
	installed, err := Install(cfg, InstallRequest{Path: source, ManifestPath: manifest})
	if err != nil {
		t.Fatal(err)
	}
	reg, err := LoadRegistry(cfg)
	if err != nil {
		t.Fatal(err)
	}
	schemas := reg.Plugins[testPlugin].OptionSchemas
	if env, secrets, err := ResolveSubprocessEnv(cfg, testPlugin, schemas); err == nil || env != nil || secrets != nil {
		t.Fatal("required options did not fail closed")
	}
	for _, tc := range []struct{ key, value string }{
		{"flag", "yes"}, {"count", "1.0"}, {"count", "9223372036854775808"},
		{"mode", "unsafe"}, {"unknown", "value"}, {"BadKey", "value"}, {"token", "bad\x00secret"},
	} {
		if err := SetOption(cfg, testPlugin, tc.key, tc.value); err == nil || strings.Contains(err.Error(), "bad\x00secret") {
			t.Fatalf("option %s accepted or leaked: %v", tc.key, err)
		}
	}
	const token = "  exact plugin secret  "
	for key, value := range map[string]string{"count": "-2", "mode": "safe", "token": token} {
		if err := SetOption(cfg, testPlugin, key, value); err != nil {
			t.Fatal(err)
		}
	}
	if err := RecordLastLoaded(cfg, testPlugin, CachedLoadRecord{
		SHA256: installed.SHA256, PluginVersion: "fixture", LoadedAt: time.Now().UTC(), OptionSchemas: schemas,
		LastError: "startup failed: " + token,
	}); err != nil {
		t.Fatal(err)
	}
	state, err := LoadState(cfg)
	if err != nil || state.Enabled[testPlugin] || state.Options[testPlugin]["count"] != "-2" || strings.Contains(readFixture(t, statePath(cfg)), token) {
		t.Fatal("cache changed or exposed options or enabled state")
	}
	if state.LastLoaded[testPlugin].LastError != "startup failed: [REDACTED]" {
		t.Fatal("load error did not mask plugin secret")
	}
	if _, exists := state.Options[testPlugin]["token"]; exists {
		t.Fatal("secret key persisted as plaintext option")
	}
	store := credentials.NewStore(cfg.Profile, cfg.DataDir)
	if got, err := store.Get("plugin:" + testPlugin + ":token"); err != nil || got != token {
		t.Fatal("credential store did not preserve exact value")
	}
	states, errs := ResolveOptionStates(cfg, testPlugin, schemas)
	if len(errs) != 0 {
		t.Fatal(errs)
	}
	for _, option := range states {
		if option.Key == "token" && (!option.Secret || option.Value != "" || !option.IsSet || option.Source != "secret-store") {
			t.Fatal("incorrect masked token metadata")
		}
		if option.Key == "flag" && (option.Source != "default" || option.Value != "false") {
			t.Fatal("incorrect option default")
		}
	}
	env, secrets, err := ResolveSubprocessEnv(cfg, testPlugin, schemas)
	if err != nil || !slices.Equal(secrets, []string{token}) ||
		!slices.Equal(env, []string{"AGENTD_PLUGIN_OPT_COUNT=-2", "AGENTD_PLUGIN_OPT_FLAG=false", "AGENTD_PLUGIN_OPT_MODE=safe", "AGENTD_PLUGIN_OPT_TOKEN=" + token}) {
		t.Fatal("unexpected subprocess option resolution")
	}
	second := cfg
	second.Profile, second.DataDir = "second", filepath.Join(t.TempDir(), "second")
	if err := SetEnabled(second, testPlugin, true); err != nil {
		t.Fatal(err)
	}
	if _, _, err := ResolveSubprocessEnv(second, testPlugin, schemas); err == nil {
		t.Fatal("second profile inherited required options")
	}
	secondState, err := LoadState(second)
	if err != nil || !IsEnabled(secondState, testPlugin) || IsEnabled(state, testPlugin) {
		t.Fatal("activation state was not profile-local")
	}
	if err := UnsetOption(cfg, testPlugin, "token"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Get("plugin:" + testPlugin + ":token"); !errors.Is(err, credentials.ErrNotFound) {
		t.Fatal("secret survived unset")
	}
}

func TestUnschematizedOptionsAndConcurrentProfileUpdates(t *testing.T) {
	cfg := testConfig(t)
	var wg sync.WaitGroup
	for _, key := range []string{"one", "two", "three", "four"} {
		wg.Go(func() {
			if err := SetOption(cfg, testPlugin, key, key); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Go(func() {
		if err := RecordLastLoaded(cfg, testPlugin, CachedLoadRecord{APIVersion: "1"}); err != nil {
			t.Error(err)
		}
	})
	wg.Go(func() {
		if err := SetEnabled(cfg, testPlugin, false); err != nil {
			t.Error(err)
		}
	})
	wg.Wait()
	state, err := LoadState(cfg)
	if err != nil || IsEnabled(state, testPlugin) || len(state.Options[testPlugin]) != 4 || state.LastLoaded[testPlugin].APIVersion != "1" {
		t.Fatalf("concurrent update lost state: %v, %v", state, err)
	}
	options, errs := ResolveOptionStates(cfg, testPlugin, []*pb.PluginOptionSchema{})
	if len(errs) != 0 || len(options) != 4 || options[0].Type != pb.PluginOptionType_PLUGIN_OPTION_TYPE_STRING {
		t.Fatal("unschematized options did not resolve as strings")
	}
}
