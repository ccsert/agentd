package acp

import (
	"encoding/json"
	"slices"
	"strings"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"go.yaml.in/yaml/v3"
)

func discoverDSH(probe nativeProbe, models bool) discovery {
	// The composed profile is a local catalog. It contains no service
	// authentication result, even when a provider has a credential.
	if !models {
		return discovery{}
	}
	type modelProvider struct {
		Models []struct {
			ID               string               `yaml:"id"`
			Name             string               `yaml:"name"`
			ContextWindow    int64                `yaml:"contextWindow"`
			ReasoningEfforts map[string]yaml.Node `yaml:"reasoningEfforts"`
		} `yaml:"models"`
	}
	var entries []dshEntry
	reply := probe("--profile", "acp", "--dump-config")
	if reply.issue != 0 {
		return discovery{issue: reply.issue}
	}
	if yaml.Unmarshal(reply.raw, &entries) != nil || entries == nil {
		return discovery{issue: invalidCatalog}
	}
	// DSH's dump does not import settings.yaml. For a legacy-only installation
	// expose those models before the first real start, without booting the
	// importer. Do not override a configured or disabled provider.
	for i, entry := range entries {
		if entry.ID != "llm-pi-ai" || entry.Name != "@deepseek-ai/dsh-llm-pi-ai" || entry.Config.Kind != 0 || dshPluginDisabled(entry.Disabled) {
			continue
		}
		if home, ok := resolveDSHHome(); ok {
			if raw, err := legacySettings(home); err == nil && len(raw) > 0 {
				entries[i].Config = legacyProvider(raw)
			}
		}
	}
	result := discovery{fromConfig: true}
	var defaultModelDisplay string
	seen := make(map[string]bool)
	for _, entry := range entries {
		if dshPluginDisabled(entry.Disabled) {
			continue
		}
		switch entry.Name {
		case "@deepseek-ai/dsh-acp":
			var config struct {
				Provider string `yaml:"provider"`
				Model    string `yaml:"model"`
			}
			if entry.Config.Decode(&config) == nil && config.Provider != "" && config.Model != "" {
				result.defaultModel = dshModelID(config.Provider, config.Model)
				defaultModelDisplay = config.Model
			}
		case "@deepseek-ai/dsh-llm-pi-ai":
			var config struct {
				Providers map[string]modelProvider `yaml:"providers"`
			}
			if entry.Config.Decode(&config) != nil {
				continue
			}
			providers := make([]string, 0, len(config.Providers))
			for provider := range config.Providers {
				providers = append(providers, provider)
			}
			slices.Sort(providers)
			for _, provider := range providers {
				for _, model := range config.Providers[provider].Models {
					if provider == "" || model.ID == "" {
						continue
					}
					efforts := make([]string, 0, len(model.ReasoningEfforts))
					for effort := range model.ReasoningEfforts {
						efforts = append(efforts, effort)
					}
					slices.Sort(efforts)
					result.models = appendNativeModel(result.models, seen, &pb.ModelDescriptor{
						Id: dshModelID(provider, model.ID), DisplayName: firstNonEmpty(model.Name, model.ID),
						ContextWindow: max(0, model.ContextWindow), ReasoningEfforts: efforts,
					})
				}
			}
		}
	}
	if result.defaultModel != "" {
		result.models = appendNativeModel(result.models, seen, &pb.ModelDescriptor{
			Id: result.defaultModel, DisplayName: defaultModelDisplay,
		})
	}
	return result
}

// DSH's composed profile can use a string reason as well as a boolean.
func dshPluginDisabled(disabled yaml.Node) bool {
	switch disabled.Tag {
	case "", "!!null":
		return false
	case "!!bool":
		var value bool
		return disabled.Decode(&value) != nil || value
	case "!!str":
		return disabled.Value != ""
	default:
		return true
	}
}

// DSH's ACP config option values are pairs, so two providers can expose the
// same model name without colliding during session/set_config_option.
func dshModelID(provider, model string) string {
	var encoded strings.Builder
	encoder := json.NewEncoder(&encoded)
	encoder.SetEscapeHTML(false)
	_ = encoder.Encode([2]string{provider, model})
	return strings.TrimSpace(encoded.String())
}
