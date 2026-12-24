package claude

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"agentd.dev/agentd/internal/runtimes"
	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var _ spi.RuntimeDriver = (*Driver)(nil)

// Driver implements the self-contained Clean-Room Claude Code bidirectional
// stream-json protocol family via spi.RuntimeDriver.
type Driver struct {
	executable string
	newCommand func(context.Context, string, ...string) *exec.Cmd
}

func New(executable string) *Driver {
	if strings.TrimSpace(executable) == "" {
		executable = "claude"
	}
	return &Driver{executable: executable, newCommand: exec.CommandContext}
}

func (d *Driver) ID() string { return "claude" }
func (d *Driver) Family() agentdv1.ProtocolFamily {
	return agentdv1.ProtocolFamily_PROTOCOL_FAMILY_CLAUDE
}
func (d *Driver) Source() string                 { return "builtin" }
func (d *Driver) SupportsSandboxExecution() bool { return true }

func (d *Driver) Probe(ctx context.Context, level agentdv1.ProbeLevel) (*agentdv1.RuntimeDescriptor, error) {
	path, err := exec.LookPath(d.executable)
	installed := err == nil
	ver := ""
	if installed {
		// Reap the process group inside the caller's budget, even during
		// a short reconnect probe.
		if deadline, ok := ctx.Deadline(); ok {
			var cancel context.CancelFunc
			ctx, cancel = context.WithDeadline(ctx, deadline.Add(-min(closeGrace, time.Until(deadline)/4)))
			defer cancel()
		}
		ver = probeVersion(ctx, path, "--version")
	}
	desc := &agentdv1.RuntimeDescriptor{
		RuntimeId:         d.ID(),
		DisplayName:       "Claude Code (stream-json)",
		ProtocolFamily:    d.Family(),
		Installed:         installed,
		Version:           ver,
		ExecutablePath:    path,
		Capabilities:      defaultCapabilities(),
		Source:            d.Source(),
		AuthState:         agentdv1.RuntimeAuthState_RUNTIME_AUTH_STATE_NOT_PROBED,
		ModelCatalogState: agentdv1.ModelCatalogState_MODEL_CATALOG_STATE_NOT_PROBED,
		ProbedAt:          timestamppb.Now(),
	}
	if installed && (level == agentdv1.ProbeLevel_PROBE_LEVEL_ACCOUNT || level == agentdv1.ProbeLevel_PROBE_LEVEL_MODELS) {
		probeInitialize(ctx, path, level, desc)
	}
	return desc, nil
}

func (d *Driver) OpenSession(ctx context.Context, req spi.OpenRequest) (spi.RuntimeSession, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	spec := req.Spec
	if anchor := spec.GetForkAnchor(); anchor != "" && (!spec.GetForkSession() || len(anchor) != 36 || uuid.Validate(anchor) != nil) {
		return nil, &spi.StartupError{Code: agentdv1.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, Message: "Claude fork_anchor requires fork_session and a message UUID"}
	}
	if spec.GetForkSession() && strings.TrimSpace(spec.GetNativeSessionHandle()) == "" {
		return nil, errors.New("native_session_handle is required for Claude fork_session")
	}
	args := []string{"-p", "--output-format", "stream-json", "--input-format", "stream-json",
		"--verbose", "--include-partial-messages", "--forward-subagent-text"}
	questions := spi.EffectiveUserQuestionsMode(spec)
	switch questions {
	case "host", "", "unattended":
	default:
		return nil, &spi.StartupError{Code: agentdv1.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, Message: fmt.Sprintf("unsupported Claude user questions mode %q", spec.GetUserQuestionsMode())}
	}
	policy, err := newMCPPolicy(spec)
	if err != nil {
		return nil, err
	}
	approvalMode := spec.GetApprovalMode()
	if policy != nil || questions == "host" || approvalMode == "auto_safe" || approvalMode == "unattended" || approvalMode == "ask" {
		args = append(args, "--permission-prompts", "host", "--permission-prompt-tool", "stdio")
	} else {
		args = append(args, "--permission-prompts", "none")
	}
	switch approvalMode {
	case "auto":
		args = append(args, "--permission-mode", "bypassPermissions")
	case "ask", "unattended", "auto_safe":
		args = append(args, "--permission-mode", "default")
	}
	switch spec.GetUserConfigurationMode() {
	case "exclude":
		args = append(args, "--setting-sources", "", "--strict-mcp-config")
	case "", "include":
	default:
		return nil, &spi.StartupError{Code: agentdv1.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, Message: fmt.Sprintf("unsupported Claude user configuration mode %q", spec.GetUserConfigurationMode())}
	}
	if policy != nil {
		args = append(args, "--settings", policy.settings())
	}
	providerEnv, err := providerEnvironment(req)
	if err != nil {
		return nil, err
	}
	instructions := spec.GetSystemInstructions()
	if skills := runtimes.SandboxSkillsPrompt(req); skills != "" {
		if instructions != "" {
			instructions += "\n\n"
		}
		instructions += skills
	}
	for _, option := range []struct{ flag, value string }{
		{"--resume", spec.GetNativeSessionHandle()},
		{"--resume-session-at", spec.GetForkAnchor()},
		{"--model", spec.GetModel()},
		{"--append-system-prompt", instructions},
		{"--effort", spec.GetReasoningEffort()},
	} {
		if option.value != "" {
			if strings.HasPrefix(option.value, "-") {
				args = append(args, option.flag+"="+option.value)
			} else {
				args = append(args, option.flag, option.value)
			}
			if option.flag == "--resume" && spec.GetForkSession() {
				args = append(args, "--fork-session")
			}
		}
	}
	config, err := mcpConfig(req)
	if err != nil {
		return nil, err
	}
	if config != "" {
		configArg := config
		if req.Sandbox != nil {
			mapped, err := runtimes.MapSandboxPath(req.Sandbox, spi.SandboxStagingConfig, config)
			if err != nil {
				_ = os.Remove(config)
				return nil, err
			}
			configArg = mapped
		}
		args = append(args, "--mcp-config", configArg)
	}
	if req.Sandbox != nil {
		return d.openSandboxSession(ctx, req, args, providerEnv, config, policy)
	}
	cmd := d.newCommand(context.WithoutCancel(ctx), d.executable, args...)
	cmd.Dir = req.ResolvedWorkdir
	env, err := spi.MergeRunEnvironment(cmd.Environ(), req.Spec)
	if err != nil {
		if config != "" {
			_ = os.Remove(config)
		}
		return nil, err
	}
	if env != nil {
		cmd.Env = env
	}
	if len(providerEnv) != 0 {
		cmd.Env = append(cmd.Environ(), providerEnv...)
	}
	tempDir, err := prepareTempDir(cmd, req.ScratchDir)
	if err != nil {
		if config != "" {
			_ = os.Remove(config)
		}
		return nil, err
	}
	s, err := startSession(ctx, cmd, spec, config, tempDir, policy)
	if err != nil {
		if config != "" {
			_ = os.Remove(config)
		}
		if tempDir != "" {
			_ = os.RemoveAll(tempDir)
		}
		return nil, err
	}
	return s, nil
}

func (d *Driver) openSandboxSession(ctx context.Context, req spi.OpenRequest, args, providerEnv []string, config string, policy *mcpPolicy) (spi.RuntimeSession, error) {
	cleanupCfg := func() {
		if config != "" {
			_ = os.Remove(config)
		}
	}
	_, claudeCfgDir, err := runtimes.EnsureSandboxSessionSubdir(req.Sandbox, "claude")
	if err != nil {
		cleanupCfg()
		return nil, err
	}
	_, homeDir, err := runtimes.EnsureSandboxSessionSubdir(req.Sandbox, "claude-home")
	if err != nil {
		cleanupCfg()
		return nil, err
	}
	envList, err := spi.MergeRunEnvironment(nil, req.Spec)
	if err != nil {
		cleanupCfg()
		return nil, err
	}
	envMap := runtimes.EnvSliceToSandboxMap(envList)
	for k, v := range runtimes.EnvSliceToSandboxMap(providerEnv) {
		envMap[k] = v
	}
	envMap["CLAUDE_CONFIG_DIR"] = claudeCfgDir
	envMap["HOME"] = homeDir
	if _, tmpDir, err := req.Sandbox.ResolveStaging(spi.SandboxStagingTmp); err == nil {
		envMap["TMPDIR"] = tmpDir
	}
	s, err := startSandboxSession(ctx, req.Sandbox, d.executable, args, envMap, req.Spec, config, policy)
	if err != nil {
		cleanupCfg()
		return nil, err
	}
	return s, nil
}

type claudeMCPServer struct {
	Type    string            `json:"type"`
	URL     string            `json:"url,omitempty"`
	Headers map[string]string `json:"headers,omitempty"`
	Command string            `json:"command,omitempty"`
	Args    []string          `json:"args,omitempty"`
	Env     map[string]string `json:"env,omitempty"`
}

func mcpConfig(req spi.OpenRequest) (string, error) {
	if len(req.Spec.GetMcpServers()) == 0 {
		return "", nil
	}
	servers := make(map[string]claudeMCPServer)
	for _, spec := range req.Spec.GetMcpServers() {
		name := spec.GetName()
		if name == "" {
			return "", fmt.Errorf("Claude MCP server name is required")
		}
		if _, exists := servers[name]; exists {
			return "", fmt.Errorf("duplicate Claude MCP server %q", name)
		}
		server := claudeMCPServer{Type: spec.GetTransport()}
		switch server.Type {
		case "http":
			server.URL = spec.GetEndpoint()
			if token := spec.GetBearerToken(); token != "" {
				if req.Host != nil {
					req.Host.RegisterSecret(token)
				}
				server.Headers = map[string]string{"Authorization": "Bearer " + token}
			}
		case "stdio":
			server.Command, server.Args, server.Env = spec.GetCommand(), spec.GetArgs(), spec.GetEnv()
		default:
			return "", fmt.Errorf("unsupported Claude MCP transport %q", server.Type)
		}
		servers[name] = server
	}
	root := os.TempDir()
	if req.ScratchDir != "" {
		var err error
		root, err = filepath.Abs(filepath.Join(req.ScratchDir, "runtime-cfg"))
		if err != nil {
			return "", fmt.Errorf("resolve Claude MCP config root: %w", err)
		}
		if err := os.MkdirAll(root, 0o700); err != nil {
			return "", fmt.Errorf("create Claude MCP config root: %w", err)
		}
	}
	file, err := os.CreateTemp(root, "agentd-claude-mcp-*.json")
	if err != nil {
		return "", fmt.Errorf("create Claude MCP config: %w", err)
	}
	err = json.NewEncoder(file).Encode(struct {
		Servers map[string]claudeMCPServer `json:"mcpServers"`
	}{Servers: servers})
	closeErr := file.Close()
	if err != nil || closeErr != nil {
		_ = os.Remove(file.Name())
		return "", fmt.Errorf("write Claude MCP config: %w", errors.Join(err, closeErr))
	}
	return file.Name(), nil
}

func defaultCapabilities() *agentdv1.RuntimeCapabilities {
	return &agentdv1.RuntimeCapabilities{
		SupportedApprovalModes: spi.CallbackApprovalModes(), SupportsUserConfigExclude: true,
		SupportsResume:          true,
		SupportsFork:            true,
		SupportsForkAnchor:      true,
		SupportsImageInput:      true,
		SupportsSteer:           true,
		SupportsWithdraw:        true,
		DurableNativeQueue:      false,
		SupportsCompact:         true,
		SupportsUserQuestions:   true,
		SupportsMcpHttp:         true,
		SupportsMcpStdio:        true,
		SupportsMcpAllowedTools: true,
		AttributionTier:         agentdv1.AttributionTier_ATTRIBUTION_TIER_ATTRIBUTED,
		RefusedOptions: map[string]string{
			"mcp_allowed_tools_user_configuration_include": "Claude requires user_configuration_mode=exclude to verify per-server allowed_tools.",
			"list_sessions": "The current Claude driver does not provide a complete history listing interface.",
		},
	}
}

func probeVersion(ctx context.Context, path string, args ...string) string {
	budget := 3 * time.Second
	if deadline, ok := ctx.Deadline(); ok {
		budget = min(budget, time.Until(deadline)/2)
	}
	pctx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	out, err := probeOutput(pctx, true, path, args...)
	if err != nil {
		return ""
	}
	return strings.TrimSpace(strings.Split(strings.TrimSpace(string(out)), "\n")[0])
}
