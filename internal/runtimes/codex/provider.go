package codex

import (
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

var providerIDPattern = regexp.MustCompile(`^[a-zA-Z0-9_-]+$`)

type providerLaunch struct {
	tempDir   string
	env, args []string
}

func configureProvider(req spi.OpenRequest, params *threadParams) (providerLaunch, error) {
	mp := req.Spec.GetModelProvider()
	baseURL := strings.TrimSpace(mp.GetBaseUrl())
	if baseURL == "" {
		// Preserve the user's existing CODEX_HOME (auth.json and config.toml)
		// when no custom ModelProviderConfig is requested.
		return providerLaunch{}, nil
	}
	id := mp.GetProviderId()
	if id == "" {
		id = "agentd_provider"
	}
	if !providerIDPattern.MatchString(id) {
		return providerLaunch{}, &spi.StartupError{Code: pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, Message: "invalid Codex model provider ID"}
	}
	var wireAPI string
	switch mp.GetWireApi() {
	case pb.ModelWireAPI_MODEL_WIRE_API_OPENAI_CHAT:
		wireAPI = "chat"
	case pb.ModelWireAPI_MODEL_WIRE_API_UNSPECIFIED, pb.ModelWireAPI_MODEL_WIRE_API_OPENAI_RESPONSES:
		wireAPI = "responses"
	default:
		return providerLaunch{}, &spi.StartupError{Code: pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, Message: fmt.Sprintf("Codex does not support model wire API %s", mp.GetWireApi())}
	}
	if req.SessionStoreDir == "" && params.ThreadID != "" {
		return providerLaunch{}, &spi.StartupError{Code: pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, Message: "Codex resume or fork with a custom model provider requires a persistent session store"}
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

	params.Model = strings.TrimPrefix(params.Model, id+"/")
	params.ModelProvider = id
	env := []string{"AGENTD_MODEL_API_KEY=" + mp.GetApiKey()}
	if req.SessionStoreDir != "" {
		home, err := sessionHomeEnvironment(req.SessionStoreDir)
		if err != nil {
			return providerLaunch{}, err
		}
		prefix := "model_providers." + id + "."
		args := []string{
			"-c", "model_provider=" + tomlString(id),
			"-c", prefix + "name=" + tomlString(id),
			"-c", prefix + "base_url=" + tomlString(baseURL),
			"-c", prefix + "env_key=" + tomlString("AGENTD_MODEL_API_KEY"),
			"-c", prefix + "wire_api=" + tomlString(wireAPI),
			"-c", prefix + "requires_openai_auth=false",
			"-c", prefix + "supports_websockets=false",
		}
		var headers []string
		for i, key := range slices.Sorted(maps.Keys(mp.GetHeaders())) {
			envKey := fmt.Sprintf("AGENTD_MODEL_HEADER_%d", i)
			headers = append(headers, tomlString(key)+" = "+tomlString(envKey))
			env = append(env, envKey+"="+mp.GetHeaders()[key])
		}
		if len(headers) != 0 {
			args = append(args, "-c", prefix+"env_http_headers={"+strings.Join(headers, ", ")+"}")
		}
		return providerLaunch{args: args, env: append(home, env...)}, nil
	}

	var config strings.Builder
	fmt.Fprintf(&config, "model_provider = %s\n\n[model_providers.%s]\nname = %s\nbase_url = %s\n", tomlString(id), id, tomlString(id), tomlString(baseURL))
	config.WriteString("env_key = \"AGENTD_MODEL_API_KEY\"\n")
	fmt.Fprintf(&config, "wire_api = %s\nrequires_openai_auth = false\nsupports_websockets = false\n", tomlString(wireAPI))
	if len(mp.GetHeaders()) > 0 {
		fmt.Fprintf(&config, "\n[model_providers.%s.http_headers]\n", id)
		for _, key := range slices.Sorted(maps.Keys(mp.GetHeaders())) {
			fmt.Fprintf(&config, "%s = %s\n", tomlString(key), tomlString(mp.GetHeaders()[key]))
		}
	}

	var root string
	if req.ScratchDir != "" {
		var err error
		root, err = filepath.Abs(filepath.Join(req.ScratchDir, "runtime-cfg"))
		if err != nil {
			return providerLaunch{}, err
		}
		if err := os.MkdirAll(root, 0700); err != nil {
			return providerLaunch{}, fmt.Errorf("create Codex provider config root: %w", err)
		}
	}
	dir, err := os.MkdirTemp(root, "agentd-codex-cfg-*")
	if err != nil {
		return providerLaunch{}, fmt.Errorf("create Codex provider directory: %w", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "config.toml"), []byte(config.String()), 0600); err != nil {
		_ = os.RemoveAll(dir)
		return providerLaunch{}, fmt.Errorf("write Codex provider config: %w", err)
	}
	return providerLaunch{tempDir: dir, env: append(env, "CODEX_HOME="+dir)}, nil
}

func sessionHomeEnvironment(root string) ([]string, error) {
	if root == "" {
		return nil, nil
	}
	home, err := filepath.Abs(filepath.Join(root, "codex"))
	if err != nil {
		return nil, fmt.Errorf("resolve Codex session directory: %w", err)
	}
	if err := os.MkdirAll(home, 0o700); err != nil {
		return nil, fmt.Errorf("create Codex session directory: %w", err)
	}
	info, err := os.Lstat(home)
	if err != nil {
		return nil, fmt.Errorf("inspect Codex session directory: %w", err)
	}
	if !info.IsDir() || runtime.GOOS != "windows" && info.Mode().Perm()&0o077 != 0 {
		return nil, fmt.Errorf("Codex session directory must be a private directory")
	}
	return []string{"CODEX_HOME=" + home}, nil
}

func tomlString(value string) string {
	// Go's JSON encoder uses TOML-compatible escapes, including \u for control bytes.
	data, _ := json.Marshal(value)
	return strings.ReplaceAll(string(data), "\x7f", `\u007f`)
}
