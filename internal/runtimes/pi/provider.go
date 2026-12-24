package pi

import (
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"agentd.dev/agentd/internal/runtimes"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

type modelConfig struct {
	ID string `json:"id"`
}

type providerConfig struct {
	BaseURL string            `json:"baseUrl"`
	APIKey  string            `json:"apiKey"`
	API     string            `json:"api"`
	Headers map[string]string `json:"headers,omitempty"`
	Models  []modelConfig     `json:"models"`
}

type providerSetup struct {
	dir, id, model string
	env            []string
}

func configureProvider(req spi.OpenRequest) (providerSetup, error) {
	model := req.Spec.GetModel()
	mp := req.Spec.GetModelProvider()
	baseURL := runtimes.NormalizeOpenAIGatewayURL(mp.GetBaseUrl(), mp.GetWireApi())
	if baseURL == "" {
		return providerSetup{model: model}, nil
	}
	id := mp.GetProviderId()
	if id == "" {
		id = "agentd_provider"
	}
	model = strings.TrimPrefix(model, id+"/")
	if model == "" {
		model = mp.GetDefaultModel()
		if model == "" {
			model = "default"
		}
	}
	var api string
	switch mp.GetWireApi() {
	case pb.ModelWireAPI_MODEL_WIRE_API_UNSPECIFIED, pb.ModelWireAPI_MODEL_WIRE_API_OPENAI_CHAT:
		api = "openai-completions"
	case pb.ModelWireAPI_MODEL_WIRE_API_OPENAI_RESPONSES:
		api = "openai-responses"
	case pb.ModelWireAPI_MODEL_WIRE_API_ANTHROPIC_MESSAGES:
		api = "anthropic-messages"
	default:
		return providerSetup{}, unsupported("Pi does not support model wire API " + mp.GetWireApi().String())
	}
	key := mp.GetApiKey()
	if key == "" {
		// Pi requires a non-empty value to select custom models. Keyless
		// endpoints can ignore this public placeholder.
		key = "agentd-no-auth"
	} else if req.Host != nil {
		req.Host.RegisterSecret(key)
	}
	env := []string{"AGENTD_PI_API_KEY=" + key}
	headers := make(map[string]string, len(mp.GetHeaders()))
	for i, name := range slices.Sorted(maps.Keys(mp.GetHeaders())) {
		value := mp.GetHeaders()[name]
		if value == "" {
			headers[name] = ""
			continue
		}
		if req.Host != nil {
			req.Host.RegisterSecret(value)
		}
		envName := fmt.Sprintf("AGENTD_PI_HEADER_%d", i+1)
		env = append(env, envName+"="+value)
		headers[name] = "${" + envName + "}"
	}
	config, err := json.Marshal(struct {
		Providers map[string]providerConfig `json:"providers"`
	}{Providers: map[string]providerConfig{id: {
		BaseURL: baseURL, APIKey: "${AGENTD_PI_API_KEY}", API: api, Headers: headers, Models: []modelConfig{{ID: model}},
	}}})
	if err != nil {
		return providerSetup{}, fmt.Errorf("encode Pi provider config: %w", err)
	}
	dir, err := newConfigDir(req.ScratchDir)
	if err != nil {
		return providerSetup{}, err
	}
	if err := os.WriteFile(filepath.Join(dir, "models.json"), config, 0600); err != nil {
		_ = os.RemoveAll(dir)
		return providerSetup{}, fmt.Errorf("write Pi provider config: %w", err)
	}
	agentDirEnv := dir
	if req.Sandbox != nil {
		mapped, err := runtimes.MapSandboxPath(req.Sandbox, spi.SandboxStagingConfig, dir)
		if err != nil {
			_ = os.RemoveAll(dir)
			return providerSetup{}, err
		}
		agentDirEnv = mapped
	}
	env = append(env, "PI_CODING_AGENT_DIR="+agentDirEnv)
	return providerSetup{dir: dir, id: id, model: model, env: env}, nil
}
