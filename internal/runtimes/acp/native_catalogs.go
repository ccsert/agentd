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
	if models {
		// Connection listings only indicate local configuration. Do not spend
		// the catalog budget on legacy credential commands before listing models.
		result = discoverOpenCodeModels(probe)
	}
	integrations := openCodeMetadata(probe, "auth", "list", "--format", "json")
	parsed, configured := openCodeConnections(integrations)
	if !parsed {
		credentials := terminalColor.ReplaceAll(probe("providers", "list", "--pure").raw, nil)
		if len(credentials) == 0 {
			credentials = terminalColor.ReplaceAll(probe("auth", "list", "--pure").raw, nil)
		}
		configured = openCodeCredentialCount.Match(credentials)
	}
	result.credentialsConfigured = configured
	return result
}

// V2 can otherwise wait for the user's background service on each command.
// Older binaries reject --standalone and still support direct discovery.
func openCodeMetadata(probe nativeProbe, args ...string) []byte {
	reply := probe(append([]string{"--standalone"}, args...)...)
	if reply.issue == pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_REQUEST_FAILED {
		return probe(args...).raw
	}
	return reply.raw
}

func discoverOpenCodeModels(probe nativeProbe) discovery {
	var result discovery
	for _, args := range [][]string{{"--standalone", "models"}, {"models", "--pure"}} {
		reply := probe(args...)
		result.models = openCodeModelCatalog(reply.raw)
		if len(result.models) > 0 {
			result.issue = 0
			break
		}
		issue := reply.issue
		if issue == 0 {
			issue = invalidCatalog
		}
		result.noteFailure(issue)
	}
	if len(result.models) == 0 {
		return result
	}
	config := openCodeMetadata(probe, "debug", "config")
	model, ok := openCodeConfiguredModel(config)
	if !ok {
		model, _ = openCodeConfiguredModel(probe("debug", "config", "--pure").raw)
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
	// Older Gemini versions interpret a bare "models" argument as a prompt.
	help := probe("--help")
	result.issue = help.failure()
	seen := make(map[string]bool)
	for _, variant := range []struct{ flag, marker string }{{"--list-models", "--list-models"}, {"models", "gemini models "}} {
		if !strings.Contains(string(help.raw), variant.marker) {
			continue
		}
		reply := probe(variant.flag, "-o", "json")
		if reply.issue != 0 {
			result.noteFailure(reply.issue)
			continue
		}
		result.issue = 0
		result.readModels(reply.raw, seen)
		if result.listed {
			break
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
	reply := probe("provider", "list", "--json")
	if reply.issue != 0 {
		return discovery{issue: reply.issue}
	}
	if json.Unmarshal(reply.raw, &cfg) != nil {
		return discovery{issue: invalidCatalog}
	}
	result := discovery{defaultModel: firstNonEmpty(cfg.Default, cfg.DefaultLegacy)}
	if result.defaultModel == "" {
		for line := range strings.SplitSeq(string(probe("provider", "list").raw), "\n") {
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
	result.listed = cfg.Models != nil
	result.fromConfig = true
	for alias, model := range cfg.Models {
		if alias != "" && model.ID != "" {
			result.models = append(result.models, &pb.ModelDescriptor{Id: alias, DisplayName: model.ID, ContextWindow: max(0, model.MaxContextSize)})
		} else {
			result.issue = invalidCatalog
		}
	}
	slices.SortFunc(result.models, func(a, b *pb.ModelDescriptor) int { return strings.Compare(a.GetId(), b.GetId()) })
	return result
}

func discoverAntigravity(probe nativeProbe, models bool) discovery {
	var result discovery
	if models {
		result = discoverAntigravityModels(probe)
	}
	result.authenticated = antigravityQuotaAvailable(probe)
	return result
}

func discoverAntigravityModels(probe nativeProbe) discovery {
	result := discovery{}
	var settings struct {
		Model string `json:"model"`
	}
	readProbeSettings(userHome(), &settings, ".gemini", "antigravity-cli", "settings.json")
	seen := make(map[string]bool)
	reply := probe("models")
	result.issue = reply.failure()
	for line := range strings.SplitSeq(string(reply.raw), "\n") {
		id, name, ok := strings.Cut(strings.TrimSpace(line), "\t")
		if !ok || strings.ContainsAny(id, " \t") {
			continue
		}
		result.models = appendNativeModel(result.models, seen, &pb.ModelDescriptor{Id: id, DisplayName: name})
		if settings.Model == id || settings.Model == name {
			result.defaultModel = id
		}
	}
	if len(result.models) == 0 && result.issue == 0 {
		result.issue = invalidCatalog
	}
	return result
}

func antigravityQuotaAvailable(probe nativeProbe) bool {
	for line := range strings.SplitSeq(string(probe("usage").raw), "\n") {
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
	help := probe("models", "--help")
	if !strings.Contains(string(help.raw), "Usage: grok models") {
		return discovery{issue: help.failure()}
	}
	var result discovery
	seen := make(map[string]bool)
	catalog := false
	reply := probe("models")
	result.issue = reply.failure()
	for line := range strings.SplitSeq(string(reply.raw), "\n") {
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
			result.listed = true
			continue
		}
		if catalog && (strings.HasPrefix(line, "- ") || strings.HasPrefix(line, "* ")) {
			id, _, _ := strings.Cut(line[2:], " ")
			result.models = appendNativeModel(result.models, seen, &pb.ModelDescriptor{Id: id})
		}
	}
	if models && !catalog && result.issue == 0 {
		result.issue = invalidCatalog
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
