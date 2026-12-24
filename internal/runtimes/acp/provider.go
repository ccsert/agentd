package acp

import (
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"agentd.dev/agentd/internal/runtimes"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

type openCodeModel struct {
	Name string `json:"name"`
}

type openCodeOptions struct {
	BaseURL string            `json:"baseURL"`
	APIKey  string            `json:"apiKey"`
	Headers map[string]string `json:"headers,omitempty"`
}

type openCodeProvider struct {
	NPM     string                   `json:"npm"`
	Name    string                   `json:"name"`
	Options openCodeOptions          `json:"options"`
	Models  map[string]openCodeModel `json:"models"`
}

type providerConfig struct {
	dir, model string
	env        []string
}

func (d *Driver) configureProvider(req spi.OpenRequest, version string) (providerConfig, error) {
	mp := req.Spec.GetModelProvider()
	if d.spec.ID != "opencode" && len(mp.GetHeaders()) != 0 {
		return providerConfig{}, &spi.StartupError{Code: pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, Message: refuseProviderHeaders}
	}
	baseURL := strings.TrimSpace(mp.GetBaseUrl())
	if baseURL == "" {
		return providerConfig{}, nil
	}
	key := mp.GetApiKey()
	if req.Host != nil {
		if key != "" {
			req.Host.RegisterSecret(key)
		}
		for _, value := range mp.GetHeaders() {
			if value != "" {
				req.Host.RegisterSecret(value)
			}
		}
	}
	var env []string
	var npm, pkg string
	switch mp.GetWireApi() {
	case pb.ModelWireAPI_MODEL_WIRE_API_ANTHROPIC_MESSAGES:
		url := strings.TrimSuffix(strings.TrimRight(baseURL, "/"), "/v1")
		env = []string{"ANTHROPIC_BASE_URL=" + url, "ANTHROPIC_API_KEY=" + key, "ANTHROPIC_AUTH_TOKEN=" + key}
		npm, pkg = "@ai-sdk/anthropic", "@opencode/ai/providers/anthropic"
	case pb.ModelWireAPI_MODEL_WIRE_API_UNSPECIFIED, pb.ModelWireAPI_MODEL_WIRE_API_OPENAI_CHAT:
		baseURL = runtimes.NormalizeOpenAIGatewayURL(baseURL, mp.GetWireApi())
		env = []string{"OPENAI_BASE_URL=" + baseURL, "OPENAI_API_KEY=" + key}
		npm, pkg = "@ai-sdk/openai-compatible", "@opencode/ai/providers/openai-compatible"
	case pb.ModelWireAPI_MODEL_WIRE_API_OPENAI_RESPONSES:
		if d.spec.ID != "opencode" {
			return providerConfig{}, &spi.StartupError{Code: pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, Message: "This ACP provider adapter has not implemented model_provider.wire_api=OPENAI_RESPONSES"}
		}
		env = []string{"OPENAI_BASE_URL=" + baseURL, "OPENAI_API_KEY=" + key}
		npm, pkg = "@ai-sdk/openai", "@opencode/ai/providers/openai-compatible/responses"
	default:
		return providerConfig{}, &spi.StartupError{Code: pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, Message: fmt.Sprintf("This ACP provider adapter has not implemented model_provider.wire_api=%s", mp.GetWireApi())}
	}
	if d.spec.ID != "opencode" {
		return providerConfig{env: env}, nil
	}

	id := mp.GetProviderId()
	if id == "" {
		id = "agentd_provider"
	}
	if strings.Contains(id, "/") {
		return providerConfig{}, &spi.StartupError{Code: pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, Message: "invalid OpenCode model provider ID"}
	}
	model := strings.TrimPrefix(req.Spec.GetModel(), id+"/")
	if model == "" {
		model = "default"
	}
	if !literalOpenCodeValue(baseURL) || !literalOpenCodeValue(id) || !literalOpenCodeValue(model) {
		return providerConfig{}, &spi.StartupError{Code: pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, Message: "OpenCode provider values must be literal"}
	}
	var keyRef string
	if key != "" {
		keyRef = openCodeReference(&env, "AGENTD_OPENCODE_API_KEY", key)
	}
	headers := make(map[string]string, len(mp.GetHeaders()))
	for i, name := range slices.Sorted(maps.Keys(mp.GetHeaders())) {
		value := mp.GetHeaders()[name]
		if !literalOpenCodeValue(name) || !literalOpenCodeValue(value) {
			return providerConfig{}, &spi.StartupError{Code: pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, Message: "OpenCode provider values must be literal"}
		}
		headers[name] = openCodeReference(&env, fmt.Sprintf("AGENTD_OPENCODE_HEADER_%d", i+1), value)
	}

	// Set the default for OpenCode versions without session/set_config_option.
	qualifiedModel := id + "/" + model
	config, err := encodeOpenCodeProvider(version, id, model, npm, pkg, openCodeOptions{
		BaseURL: baseURL, APIKey: keyRef, Headers: headers,
	})
	if err != nil {
		return providerConfig{}, fmt.Errorf("encode OpenCode provider config: %w", err)
	}
	var root string
	if req.ScratchDir != "" {
		root, err = filepath.Abs(filepath.Join(req.ScratchDir, "runtime-cfg"))
		if err != nil {
			return providerConfig{}, err
		}
		if err := os.MkdirAll(root, 0700); err != nil {
			return providerConfig{}, fmt.Errorf("create OpenCode provider config root: %w", err)
		}
	}
	dir, err := os.MkdirTemp(root, "agentd-acp-cfg-*")
	if err != nil {
		return providerConfig{}, fmt.Errorf("create OpenCode provider directory: %w", err)
	}
	if err := writeOpenCodeConfig(dir, config); err != nil {
		_ = os.RemoveAll(dir)
		return providerConfig{}, fmt.Errorf("write OpenCode provider config: %w", err)
	}
	cfgDir := dir
	cfgFile := filepath.Join(dir, "opencode", "opencode.json")
	cfgSubdir := filepath.Join(dir, "opencode")
	if req.Sandbox != nil {
		var mapErr error
		if cfgDir, mapErr = runtimes.MapSandboxPath(req.Sandbox, spi.SandboxStagingConfig, dir); mapErr != nil {
			_ = os.RemoveAll(dir)
			return providerConfig{}, mapErr
		}
		cfgSubdir = strings.TrimRight(cfgDir, "/") + "/opencode"
		cfgFile = cfgSubdir + "/opencode.json"
	}
	return providerConfig{dir: dir, model: qualifiedModel, env: append(env, "XDG_CONFIG_HOME="+cfgDir,
		"OPENCODE_CONFIG="+cfgFile,
		"OPENCODE_CONFIG_DIR="+cfgSubdir,
		"OPENCODE_CONFIG_CONTENT="+string(config))}, nil
}

func openCodeConfigV2(version string) bool {
	version = strings.TrimPrefix(strings.TrimSpace(version), "opencode ")
	major, rest, ok := strings.Cut(strings.TrimPrefix(version, "v"), ".")
	number, err := strconv.Atoi(major)
	return ok && rest != "" && err == nil && number >= 2
}

func encodeOpenCodeProvider(version, id, model, npm, pkg string, options openCodeOptions) ([]byte, error) {
	const schema = "https://opencode.ai/config.json"
	models := map[string]openCodeModel{model: {Name: model}}
	qualified := id + "/" + model
	if openCodeConfigV2(version) {
		type provider struct {
			Package  string                   `json:"package"`
			Name     string                   `json:"name"`
			Settings openCodeOptions          `json:"settings"`
			Headers  map[string]string        `json:"headers,omitempty"`
			Models   map[string]openCodeModel `json:"models"`
		}
		headers := options.Headers
		options.Headers = nil
		return json.Marshal(struct {
			Schema    string              `json:"$schema"`
			Providers map[string]provider `json:"providers"`
			Model     string              `json:"model"`
		}{
			Schema:    schema,
			Providers: map[string]provider{id: {Package: pkg, Name: id, Settings: options, Headers: headers, Models: models}},
			Model:     qualified,
		})
	}
	return json.Marshal(struct {
		Schema   string                      `json:"$schema"`
		Provider map[string]openCodeProvider `json:"provider"`
		Model    string                      `json:"model"`
	}{
		Schema:   schema,
		Provider: map[string]openCodeProvider{id: {NPM: npm, Name: id, Options: options, Models: models}},
		Model:    qualified,
	})
}

func literalOpenCodeValue(value string) bool {
	return !strings.Contains(value, "{env:") && !strings.Contains(value, "{file:")
}

func openCodeReference(env *[]string, name, value string) string {
	// OpenCode substitutes env values before parsing JSON, then resolves
	// file references. Escape JSON string content and hide opening braces
	// until parsing so a credential cannot introduce another reference.
	quoted, _ := json.Marshal(value)
	content := strings.ReplaceAll(string(quoted[1:len(quoted)-1]), "{", `\u007b`)
	*env = append(*env, name+"="+content)
	return "{env:" + name + "}"
}

func writeOpenCodeConfig(dir string, config []byte) error {
	subdir := filepath.Join(dir, "opencode")
	if err := os.Mkdir(subdir, 0700); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(subdir, "opencode.json"), config, 0600)
}
