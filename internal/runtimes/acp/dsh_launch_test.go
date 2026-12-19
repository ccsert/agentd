package acp

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"agentd.dev/agentd/internal/spi"
	"go.yaml.in/yaml/v3"
)

const legacyExample = `llm-pi-ai:
  providers:
    custom:
      apiKeyEnv: EXAMPLE_KEY
      models: [{id: sample, name: Example, contextWindow: 4096}]
`

func TestDSHOnlyAlreadyAppliedSettingsAreRedundant(t *testing.T) {
	var active yaml.Node
	if err := yaml.Unmarshal([]byte("providers: {custom: {models: [{contextWindow: 4096, name: Example, id: sample}], apiKeyEnv: EXAMPLE_KEY}}"), &active); err != nil {
		t.Fatal(err)
	}
	if !legacyMatches([]byte(legacyExample), *active.Content[0]) {
		t.Fatal("same settings, different key order")
	}
	for _, different := range []string{
		strings.Replace(legacyExample, "EXAMPLE_KEY", "OTHER_KEY", 1), legacyExample + "other: true\n",
		legacyExample + "---\nother: false", legacyExample + "llm-pi-ai: {}", "bad: [", "", "llm-pi-ai: null",
	} {
		if legacyMatches([]byte(different), *active.Content[0]) {
			t.Fatal("different legacy document declared redundant")
		}
	}
}

func TestDSHLegacyCatalogBeforeFirstLaunch(t *testing.T) {
	home := t.TempDir()
	t.Setenv("DSH_HOME", home)
	path := filepath.Join(home, legacyFile)
	if err := os.WriteFile(path, []byte(legacyExample), 0600); err != nil {
		t.Fatal(err)
	}
	const plugin = "- id: llm-pi-ai\n  name: '@deepseek-ai/dsh-llm-pi-ai'\n"
	read := func(extra string) discovery {
		return discoverDSH(fixtureNativeProbe(map[string]string{"--profile acp --dump-config": plugin + extra}), true)
	}
	catalog := read("")
	if len(catalog.models) != 1 || catalog.models[0].Id != dshModelID("custom", "sample") || catalog.models[0].ContextWindow != 4096 || strings.Contains(catalog.models[0].String(), "EXAMPLE_KEY") {
		t.Fatal("legacy catalog selection")
	}
	if len(read("  disabled: true\n").models) > 0 || len(read("  config: {providers: {}}\n").models) > 0 {
		t.Fatal("overrode active profile")
	}
	if raw, err := os.ReadFile(path); err != nil || !bytes.Equal(raw, []byte(legacyExample)) {
		t.Fatal("reading catalog mutated old settings")
	}
	if err := os.Truncate(path, maxLegacyBytes+1); err != nil {
		t.Fatal(err)
	}
	if _, err := legacySettings(home); !errors.Is(err, spi.ErrWarmUnavailable) {
		t.Fatal("oversized file accepted")
	}
}

func TestDSHLegacyLinkIsNotImported(t *testing.T) {
	home := t.TempDir()
	t.Setenv("DSH_HOME", home)
	target := filepath.Join(t.TempDir(), "settings")
	if err := os.WriteFile(target, []byte(legacyExample), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, filepath.Join(home, legacyFile)); err != nil {
		t.Skip(err)
	}
	if _, err := legacySettings(home); !errors.Is(err, spi.ErrWarmUnavailable) || dshBuiltinDriver().SupportsProcessPreparation() {
		t.Fatal("legacy symlink accepted")
	}
}
