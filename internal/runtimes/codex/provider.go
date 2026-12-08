package codex

import (
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

var providerIDPattern = regexp.MustCompile(`^[a-zA-Z0-9_-]+$`)

func configureProvider(req spi.OpenRequest, params *threadParams) (dir string, env []string, err error) {
	mp := req.Spec.GetModelProvider()
	baseURL := strings.TrimSpace(mp.GetBaseUrl())
	if baseURL == "" {
		return "", nil, nil
	}
	id := mp.GetProviderId()
	if id == "" {
		id = "agentd_provider"
	}
	if !providerIDPattern.MatchString(id) {
		return "", nil, fmt.Errorf("%s: invalid Codex model provider ID", pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION)
	}
	var wireAPI string
	switch mp.GetWireApi() {
	case pb.ModelWireAPI_MODEL_WIRE_API_OPENAI_CHAT:
		wireAPI = "chat"
	case pb.ModelWireAPI_MODEL_WIRE_API_UNSPECIFIED, pb.ModelWireAPI_MODEL_WIRE_API_OPENAI_RESPONSES:
		wireAPI = "responses"
	default:
		return "", nil, fmt.Errorf("%s: Codex does not support model wire API %s", pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, mp.GetWireApi())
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

	var config strings.Builder
	fmt.Fprintf(&config, "model_provider = %s\n\n[model_providers.%s]\nname = %s\nbase_url = %s\n", tomlString(id), id, tomlString(id), tomlString(baseURL))
	config.WriteString("env_key = \"AGENTD_MODEL_API_KEY\"\n")
	fmt.Fprintf(&config, "wire_api = %s\nrequires_openai_auth = false\n", tomlString(wireAPI))
	if len(mp.GetHeaders()) > 0 {
		fmt.Fprintf(&config, "\n[model_providers.%s.http_headers]\n", id)
		for _, key := range slices.Sorted(maps.Keys(mp.GetHeaders())) {
			fmt.Fprintf(&config, "%s = %s\n", tomlString(key), tomlString(mp.GetHeaders()[key]))
		}
	}

	var root string
	if req.ScratchDir != "" {
		root, err = filepath.Abs(filepath.Join(req.ScratchDir, "runtime-cfg"))
		if err != nil {
			return "", nil, err
		}
		if err := os.MkdirAll(root, 0700); err != nil {
			return "", nil, fmt.Errorf("create Codex provider config root: %w", err)
		}
	}
	dir, err = os.MkdirTemp(root, "agentd-codex-cfg-*")
	if err != nil {
		return "", nil, fmt.Errorf("create Codex provider directory: %w", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "config.toml"), []byte(config.String()), 0600); err != nil {
		_ = os.RemoveAll(dir)
		return "", nil, fmt.Errorf("write Codex provider config: %w", err)
	}
	params.Model = strings.TrimPrefix(params.Model, id+"/")
	return dir, []string{"CODEX_HOME=" + dir, "AGENTD_MODEL_API_KEY=" + mp.GetApiKey()}, nil
}

func tomlString(value string) string {
	// Go's JSON encoder uses TOML-compatible escapes, including \u for control bytes.
	data, _ := json.Marshal(value)
	return strings.ReplaceAll(string(data), "\x7f", `\u007f`)
}
