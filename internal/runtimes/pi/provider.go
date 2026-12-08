package pi

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"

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

func configureProvider(req spi.OpenRequest) (dir, id, model string, err error) {
	model = req.Spec.GetModel()
	mp := req.Spec.GetModelProvider()
	baseURL := strings.TrimSpace(mp.GetBaseUrl())
	if baseURL == "" {
		return "", "", model, nil
	}
	id = mp.GetProviderId()
	if id == "" {
		id = "agentd_provider"
	}
	model = strings.TrimPrefix(model, id+"/")
	if model == "" {
		model = "default"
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
		return "", "", "", unsupported("Pi does not support model wire API " + mp.GetWireApi().String())
	}
	if req.Host != nil {
		if key := mp.GetApiKey(); key != "" {
			req.Host.RegisterSecret(key)
		}
		for _, value := range mp.GetHeaders() {
			if value != "" {
				req.Host.RegisterSecret(value)
			}
		}
	}
	headers := make(map[string]string, len(mp.GetHeaders()))
	for name, value := range mp.GetHeaders() {
		headers[name] = literalConfigValue(value)
	}
	config, err := json.Marshal(struct {
		Providers map[string]providerConfig `json:"providers"`
	}{Providers: map[string]providerConfig{id: {
		BaseURL: baseURL, APIKey: literalConfigValue(mp.GetApiKey()), API: api, Headers: headers, Models: []modelConfig{{ID: model}},
	}}})
	if err != nil {
		return "", "", "", fmt.Errorf("encode Pi provider config: %w", err)
	}
	var root string
	if req.ScratchDir != "" {
		root, err = filepath.Abs(filepath.Join(req.ScratchDir, "runtime-cfg"))
		if err != nil {
			return "", "", "", err
		}
		if err := os.MkdirAll(root, 0700); err != nil {
			return "", "", "", fmt.Errorf("create Pi provider config root: %w", err)
		}
	}
	dir, err = os.MkdirTemp(root, "agentd-pi-cfg-*")
	if err != nil {
		return "", "", "", fmt.Errorf("create Pi provider directory: %w", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "models.json"), config, 0600); err != nil {
		_ = os.RemoveAll(dir)
		return "", "", "", fmt.Errorf("write Pi provider config: %w", err)
	}
	return dir, id, model, nil
}

// Pi resolves leading ! as a shell command and interpolates dollar references.
func literalConfigValue(value string) string {
	value = strings.ReplaceAll(value, "$", "$$")
	if strings.HasPrefix(value, "!") {
		return "$" + value
	}
	return value
}
