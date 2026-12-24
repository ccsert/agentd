package pi

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"maps"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"agentd.dev/agentd/internal/runtimes"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/google/uuid"
)

const managedProtocol = "agentd-pi-managed-v1"

//go:embed extensions/managed.ts
var managedExtension []byte

var serverName = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)

type managedPolicy struct {
	Approval  string                  `json:"approval"`
	Questions string                  `json:"questions"`
	Token     string                  `json:"token"`
	Servers   map[string]serverPolicy `json:"servers"`
}

type serverPolicy struct {
	Locked  bool     `json:"locked"`
	Allowed []string `json:"allowed,omitempty"`
}

type mcpConfig struct {
	Servers map[string]mcpServer `json:"mcpServers"`
}

type mcpServer struct {
	Type         string            `json:"type,omitempty"`
	Command      string            `json:"command,omitempty"`
	Args         []string          `json:"args,omitempty"`
	Env          map[string]string `json:"env,omitempty"`
	URL          string            `json:"url,omitempty"`
	Headers      map[string]string `json:"headers,omitempty"`
	Exposure     string            `json:"exposure,omitempty"`
	ToolExposure map[string]string `json:"toolExposure,omitempty"`
}

func managedRun(spec *pb.RunSpec) (bool, error) {
	approval := spec.GetApprovalMode()
	if approval != "" && !slices.Contains(spi.CallbackApprovalModes(), approval) {
		return false, unsupported(fmt.Sprintf("Pi does not support approval_mode=%q", approval))
	}
	questions := spec.GetUserQuestionsMode()
	if questions != "" && questions != "host" && questions != "unattended" {
		return false, unsupported(fmt.Sprintf("Pi does not support user_questions_mode=%q", questions))
	}
	mode := spec.GetUserConfigurationMode()
	if mode != "" && mode != "include" && mode != "exclude" {
		return false, unsupported(fmt.Sprintf("Pi does not support user_configuration_mode=%q", mode))
	}
	gate := approval == "ask" || approval == "auto_safe" || approval == "unattended" || questions == "host"
	if mode == "include" {
		for _, server := range spec.GetMcpServers() {
			gate = gate || server.GetLocked() || len(server.GetAllowedTools()) > 0
		}
		if gate {
			return false, unsupported("Pi user_configuration_mode=include can load arbitrary extensions that bypass host interaction and MCP tool policy")
		}
		if len(spec.GetMcpServers()) > 0 || strings.TrimSpace(spec.GetModelProvider().GetBaseUrl()) != "" {
			return false, unsupported("Pi user_configuration_mode=include cannot be combined with injected MCP or model configuration in a private agent directory")
		}
	}
	return mode == "exclude" || gate || len(spec.GetMcpServers()) > 0, nil
}

func newConfigDir(scratch string) (string, error) {
	var root string
	if scratch != "" {
		var err error
		root, err = filepath.Abs(filepath.Join(scratch, "runtime-cfg"))
		if err != nil {
			return "", err
		}
		if err := os.MkdirAll(root, 0o700); err != nil {
			return "", fmt.Errorf("create Pi configuration root: %w", err)
		}
	}
	dir, err := os.MkdirTemp(root, "agentd-pi-cfg-*")
	if err != nil {
		return "", fmt.Errorf("create Pi private configuration: %w", err)
	}
	return dir, nil
}

func setupManaged(req spi.OpenRequest, dir string, modelEnv []string) (policy managedPolicy, args, env []string, err error) {
	spec := req.Spec
	policy = managedPolicy{
		Approval: spec.GetApprovalMode(), Questions: spi.EffectiveUserQuestionsMode(spec),
		Token: uuid.NewString(), Servers: make(map[string]serverPolicy),
	}
	config := mcpConfig{Servers: make(map[string]mcpServer)}
	for _, server := range spec.GetMcpServers() {
		name := server.GetName()
		namespace := strings.ReplaceAll(name, "-", "_")
		if !serverName.MatchString(name) {
			return policy, nil, nil, unsupported("Pi MCP server name cannot be mapped to an unambiguous namespace")
		}
		if _, exists := policy.Servers[namespace]; exists {
			return policy, nil, nil, unsupported("Pi MCP server names share the same normalized namespace")
		}
		wire, serverEnv, err := projectMCP(req.Host, server, len(config.Servers)+1)
		if err != nil {
			return policy, nil, nil, err
		}
		config.Servers[name] = wire
		policy.Servers[namespace] = serverPolicy{Locked: server.GetLocked(), Allowed: server.GetAllowedTools()}
		env = append(env, serverEnv...)
	}
	// Pi's stdio transport inherits the parent environment. Clear the
	// projection variables after Pi resolves each server's explicit env.
	references := append(slices.Clone(env), modelEnv...)
	for name, server := range config.Servers {
		if server.Command == "" {
			continue
		}
		for _, entry := range references {
			key, _, _ := strings.Cut(entry, "=")
			if key == "PI_CODING_AGENT_DIR" {
				continue
			}
			if _, explicit := server.Env[key]; !explicit {
				server.Env[key] = ""
			}
		}
		config.Servers[name] = server
	}
	extensionPath := filepath.Join(dir, "managed.ts")
	if err := os.WriteFile(extensionPath, managedExtension, 0o600); err != nil {
		return policy, nil, nil, fmt.Errorf("write Pi managed extension: %w", err)
	}
	if err := writeConfig(dir, "policy.json", policy); err != nil {
		return policy, nil, nil, err
	}
	agentDirArg, extArg := dir, extensionPath
	if req.Sandbox != nil {
		var mapErr error
		if agentDirArg, mapErr = runtimes.MapSandboxPath(req.Sandbox, spi.SandboxStagingConfig, dir); mapErr != nil {
			return policy, nil, nil, mapErr
		}
		if extArg, mapErr = runtimes.MapSandboxPath(req.Sandbox, spi.SandboxStagingConfig, extensionPath); mapErr != nil {
			return policy, nil, nil, mapErr
		}
	}
	args = []string{"--agent-dir", agentDirArg, "--no-approve", "--no-extensions", "--no-skills",
		"--no-context-files", "--no-prompt-templates", "--no-themes", "-e", extArg}
	if len(config.Servers) == 0 {
		args = append(args, "--no-mcp")
	} else {
		if err := writeConfig(dir, "mcp.json", config); err != nil {
			return policy, nil, nil, err
		}
		// Codemode is needed for unrestricted servers and schemas Pi cannot
		// declare directly. Its nested calls also run the managed tool hook.
		args = append(args, "-e", "builtin:mcp", "-e", "builtin:codemode")
	}
	return policy, args, env, nil
}

func projectMCP(host spi.HostRuntime, spec *pb.McpServerSpec, index int) (mcpServer, []string, error) {
	var wire mcpServer
	var env []string
	secret := func(value string) string {
		if value == "" {
			return ""
		}
		if host != nil {
			host.RegisterSecret(value)
		}
		name := fmt.Sprintf("AGENTD_PI_MCP_%d_%d", index, len(env)+1)
		env = append(env, name+"="+value)
		return "${" + name + "}"
	}
	switch spec.GetTransport() {
	case "stdio":
		if strings.TrimSpace(spec.GetCommand()) == "" || spec.GetBearerToken() != "" {
			return wire, nil, unsupported("Pi stdio MCP requires a command and accepts credentials through env")
		}
		wire.Command, wire.Args = spec.GetCommand(), spec.GetArgs()
		wire.Env = make(map[string]string, len(spec.GetEnv()))
		for _, key := range slices.Sorted(maps.Keys(spec.GetEnv())) {
			value := spec.GetEnv()[key]
			if key == "" || strings.ContainsAny(key, "=\x00") || strings.ContainsRune(value, 0) {
				return wire, nil, unsupported("Pi stdio MCP contains an invalid environment entry")
			}
			wire.Env[key] = secret(value)
		}
	case "http":
		endpoint, err := url.Parse(spec.GetEndpoint())
		if err != nil || endpoint.Hostname() == "" || endpoint.User != nil || endpoint.Fragment != "" ||
			(endpoint.Scheme != "http" && endpoint.Scheme != "https") {
			return wire, nil, unsupported("Pi HTTP MCP requires an HTTP(S) endpoint without embedded credentials or fragments")
		}
		if len(spec.GetEnv()) != 0 || strings.ContainsAny(spec.GetBearerToken(), "\r\n\x00") {
			return wire, nil, unsupported("Pi HTTP MCP requires a valid bearer token and does not accept stdio env")
		}
		wire.Type, wire.URL = "streamable-http", spec.GetEndpoint()
		if token := secret(spec.GetBearerToken()); token != "" {
			wire.Headers = map[string]string{"Authorization": "Bearer " + token}
		}
	default:
		return wire, nil, unsupported("Pi MCP supports stdio and Streamable HTTP; legacy SSE and other transports are unavailable")
	}
	if len(spec.GetAllowedTools()) > 0 {
		wire.Exposure = "hidden"
		wire.ToolExposure = make(map[string]string, len(spec.GetAllowedTools()))
		for _, name := range spec.GetAllowedTools() {
			if name == "" || strings.ContainsAny(name, "*\x00") || name == "__proto__" {
				return wire, nil, unsupported("Pi MCP allowed_tools entry cannot be expressed as an exact toolExposure key")
			}
			wire.ToolExposure[name] = "direct"
		}
	} else if spec.GetLocked() {
		wire.Exposure = "direct"
	}
	return wire, env, nil
}

func writeConfig(dir, name string, value any) error {
	data, err := json.Marshal(value)
	if err == nil {
		err = os.WriteFile(filepath.Join(dir, name), data, 0o600)
	}
	if err != nil {
		return fmt.Errorf("write Pi %s: %w", name, err)
	}
	return nil
}
