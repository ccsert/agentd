package acp

import (
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

var (
	terminalColor           = regexp.MustCompile("\x1b\\[[0-9;]*m")
	openCodeModelID         = regexp.MustCompile("^[a-zA-Z0-9_.-]+/[^[:space:]]+$")
	openCodeCredentialCount = regexp.MustCompile("(?m)^[^0-9\\n]*([1-9][0-9]*) credentials?[^[:graph:]\\n]*$")
)

func discoverOpenCode(probe nativeProbe, models bool) discovery {
	var result discovery
	integrations := probe("auth", "list", "--format", "json")
	parsed, configured := openCodeConnections(integrations)
	if !parsed {
		credentials := terminalColor.ReplaceAll(probe("providers", "list", "--pure"), nil)
		if len(credentials) == 0 {
			credentials = terminalColor.ReplaceAll(probe("auth", "list", "--pure"), nil)
		}
		configured = openCodeCredentialCount.Match(credentials)
	}
	result.credentialsConfigured = configured
	if !models {
		return result
	}

	result.models = openCodeModelCatalog(probe("--standalone", "models"))
	if len(result.models) == 0 {
		result.models = openCodeModelCatalog(probe("models", "--pure"))
	}
	config := probe("debug", "config")
	model, ok := openCodeConfiguredModel(config)
	if !ok {
		model, _ = openCodeConfiguredModel(probe("debug", "config", "--pure"))
	}
	for _, entry := range result.models {
		if entry.GetId() == model {
			result.defaultModel = model
			break
		}
	}
	return result
}

func openCodeModelCatalog(raw []byte) []*pb.ModelDescriptor {
	var models []*pb.ModelDescriptor
	seen := make(map[string]bool)
	for line := range strings.SplitSeq(string(terminalColor.ReplaceAll(raw, nil)), "\n") {
		if id := strings.TrimSpace(line); openCodeModelID.MatchString(id) {
			models = appendNativeModel(models, seen, &pb.ModelDescriptor{Id: id})
		}
	}
	return models
}

func openCodeConnections(raw []byte) (parsed, configured bool) {
	var integrations []struct {
		Connections []struct {
			Type string `json:"type"`
			ID   string `json:"id"`
		} `json:"connections"`
	}
	if json.Unmarshal(raw, &integrations) != nil || integrations == nil {
		return false, false
	}
	for _, integration := range integrations {
		for _, connection := range integration.Connections {
			// A persisted credential reference confirms local configuration.
			// The CLI does not check whether the service accepts it.
			if connection.Type == "credential" && connection.ID != "" {
				return true, true
			}
		}
	}
	return true, false
}

func openCodeConfiguredModel(raw []byte) (string, bool) {
	type config struct {
		Model string `json:"model"`
	}
	var legacy *config
	if json.Unmarshal(raw, &legacy) == nil && legacy != nil {
		return legacy.Model, true
	}
	var sources []struct {
		Type string  `json:"type"`
		Info *config `json:"info"`
	}
	if json.Unmarshal(raw, &sources) != nil || sources == nil {
		return "", false
	}
	// V2 lists source documents instead of the merged configuration. Report
	// a model only when the explicit values agree and the catalog confirms it.
	var model string
	for _, source := range sources {
		switch source.Type {
		case "directory":
			continue
		case "document":
			if source.Info == nil {
				return "", true
			}
		default:
			return "", true
		}
		if candidate := source.Info.Model; candidate != "" {
			if model != "" && model != candidate {
				return "", true
			}
			model = candidate
		}
	}
	return model, true
}

func discoverGemini(probe nativeProbe, models bool) discovery {
	home := firstNonEmpty(os.Getenv("GEMINI_CLI_HOME"), userHome())
	var settings struct {
		Model struct {
			Name string `json:"name"`
		}
		Security struct {
			Auth struct {
				SelectedType string `json:"selectedType"`
			}
		}
	}
	readProbeSettings(home, &settings, ".gemini", "settings.json")
	authType := settings.Security.Auth.SelectedType
	result := discovery{credentialsConfigured: (authType == "" || authType == "gemini-api-key") &&
		strings.TrimSpace(os.Getenv("GEMINI_API_KEY")) != ""}
	if !models {
		return result
	}
	var entries []struct {
		probeModel
		ContextLimits struct {
			InputTokens int64 `json:"inputTokens"`
		} `json:"contextLimits"`
	}
	// Older Gemini versions interpret a bare "models" argument as a prompt.
	help := string(probe("--help"))
	if strings.Contains(help, "--list-models") {
		if json.Unmarshal(probe("--list-models", "-o", "json"), &entries) != nil {
			entries = nil
		}
	}
	if len(entries) == 0 && strings.Contains(help, "gemini models ") {
		if json.Unmarshal(probe("models", "-o", "json"), &entries) != nil {
			entries = nil
		}
	}
	seen := make(map[string]bool)
	for _, entry := range entries {
		limit := entry.ContextTokens()
		if entry.ContextLimits.InputTokens > 0 {
			limit = entry.ContextLimits.InputTokens
		}
		result.models = appendNativeModel(result.models, seen, &pb.ModelDescriptor{
			Id: firstNonEmpty(entry.ModelID, entry.ID), DisplayName: firstNonEmpty(entry.DisplayName, entry.Name),
			ContextWindow: limit, ReasoningEfforts: entry.ReasoningEfforts,
		})
		if entry.IsDefault {
			result.defaultModel = firstNonEmpty(entry.ModelID, entry.ID)
		}
	}
	if seen["auto"] && result.defaultModel == "" {
		// Gemini uses its auto alias when no configured or requested model is present.
		result.defaultModel = "auto"
	}
	result.defaultModel = firstNonEmpty(os.Getenv("GEMINI_MODEL"), settings.Model.Name, result.defaultModel)
	return result
}

func discoverKimi(probe nativeProbe, models bool) discovery {
	var cfg struct {
		Default       string `json:"default_model"`
		DefaultLegacy string `json:"defaultModel"`
		Providers     map[string]struct {
			APIKey    string `json:"apiKey"`
			APIKeyEnv string `json:"apiKeyEnv"`
			OAuth     *struct {
				Storage string `json:"storage"`
				Key     string `json:"key"`
			} `json:"oauth"`
			Env map[string]string `json:"env"`
		} `json:"providers"`
		Models map[string]struct {
			ID             string `json:"model"`
			Provider       string `json:"provider"`
			MaxContextSize int64  `json:"maxContextSize"`
		} `json:"models"`
	}
	if json.Unmarshal(probe("provider", "list", "--json"), &cfg) != nil {
		return discovery{}
	}
	result := discovery{defaultModel: firstNonEmpty(cfg.Default, cfg.DefaultLegacy)}
	if result.defaultModel == "" {
		for line := range strings.SplitSeq(string(probe("provider", "list")), "\n") {
			if model, ok := strings.CutPrefix(strings.TrimSpace(line), "Default model:"); ok {
				result.defaultModel = strings.TrimSpace(model)
				break
			}
		}
	}
	provider := cfg.Providers[cfg.Models[result.defaultModel].Provider]
	result.credentialsConfigured = firstNonEmpty(provider.APIKey, provider.APIKeyEnv) != "" ||
		provider.OAuth != nil && provider.OAuth.Storage != "" && provider.OAuth.Key != ""
	for name, value := range provider.Env {
		if strings.HasSuffix(name, "_API_KEY") && strings.TrimSpace(value) != "" {
			result.credentialsConfigured = true
			break
		}
	}
	if !models {
		result.defaultModel = ""
		return result
	}
	for alias, model := range cfg.Models {
		if alias != "" && model.ID != "" {
			result.models = append(result.models, &pb.ModelDescriptor{Id: alias, DisplayName: model.ID, ContextWindow: max(0, model.MaxContextSize)})
		}
	}
	slices.SortFunc(result.models, func(a, b *pb.ModelDescriptor) int { return strings.Compare(a.GetId(), b.GetId()) })
	return result
}

func discoverAntigravity(probe nativeProbe, models bool) discovery {
	result := discovery{}
	if !models {
		result.authenticated = antigravityQuotaAvailable(probe)
		return result
	}
	var settings struct {
		Model string `json:"model"`
	}
	readProbeSettings(userHome(), &settings, ".gemini", "antigravity-cli", "settings.json")
	seen := make(map[string]bool)
	for line := range strings.SplitSeq(string(probe("models")), "\n") {
		id, name, ok := strings.Cut(strings.TrimSpace(line), "\t")
		if !ok || strings.ContainsAny(id, " \t") {
			continue
		}
		result.models = appendNativeModel(result.models, seen, &pb.ModelDescriptor{Id: id, DisplayName: name})
		if settings.Model == id || settings.Model == name {
			result.defaultModel = id
		}
	}
	result.authenticated = antigravityQuotaAvailable(probe)
	return result
}

func antigravityQuotaAvailable(probe nativeProbe) bool {
	for line := range strings.SplitSeq(string(probe("usage")), "\n") {
		fields := strings.Split(strings.TrimSpace(line), "\t")
		if len(fields) >= 3 && strings.HasSuffix(fields[1], "Limit Remaining") {
			if percentage, err := strconv.ParseFloat(strings.TrimSuffix(fields[2], "%"), 64); err == nil &&
				strings.HasSuffix(fields[2], "%") && percentage >= 0 && percentage <= 100 {
				return true
			}
		}
	}
	return false
}

func discoverGrok(probe nativeProbe, models bool) discovery {
	if !strings.Contains(string(probe("models", "--help")), "Usage: grok models") {
		return discovery{}
	}
	var result discovery
	seen := make(map[string]bool)
	catalog := false
	for line := range strings.SplitSeq(string(probe("models")), "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "Model '") && strings.HasSuffix(line, "' is using its own API key.") {
			result.credentialsConfigured = true
		}
		if !models {
			continue
		}
		if id, ok := strings.CutPrefix(line, "Default model: "); ok {
			result.defaultModel = id
		}
		if line == "Available models:" {
			catalog = true
			continue
		}
		if catalog && (strings.HasPrefix(line, "- ") || strings.HasPrefix(line, "* ")) {
			id, _, _ := strings.Cut(line[2:], " ")
			result.models = appendNativeModel(result.models, seen, &pb.ModelDescriptor{Id: id})
		}
	}
	return result
}

func userHome() string {
	home, _ := os.UserHomeDir()
	return home
}

func readProbeSettings(home string, target any, parts ...string) {
	if home == "" {
		return
	}
	path := filepath.Join(append([]string{home}, parts...)...)
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() > maxNativeProbeOutput {
		return
	}
	raw, err := os.ReadFile(path)
	if err == nil {
		_ = json.Unmarshal(raw, target)
	}
}
