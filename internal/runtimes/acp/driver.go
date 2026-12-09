package acp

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

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/procgroup"
	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	acpsdk "github.com/coder/acp-go-sdk"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var _ spi.RuntimeDriver = (*Driver)(nil)

// Spec describes an ACP-compatible CLI runtime (built-in preset or declarative
// zero-code YAML loaded from ~/.agentd/runtimes.d/*.yaml).
type Spec struct {
	ID             string
	DisplayName    string
	Executable     string
	Args           []string
	VersionArgs    []string
	Source         string // "builtin" or "manifest"
	EnvAllowlist   []string
	SupportsResume bool
	SupportsSteer  bool
	Attribution    agentdv1.AttributionTier
	discover       nativeDiscovery
}

// BuiltinPresets returns the built-in ACP-family runtimes supported out of the box.
func BuiltinPresets() []Spec {
	return []Spec{
		{
			ID: "opencode", DisplayName: "OpenCode (ACP)", Executable: "opencode",
			discover: discoverOpenCode,
			Args:     []string{"acp"}, VersionArgs: []string{"--version"}, Source: "builtin",
			SupportsSteer: true, Attribution: agentdv1.AttributionTier_ATTRIBUTION_TIER_NESTED,
		},
		{
			ID: "antigravity", DisplayName: "Antigravity (ACP)", Executable: "agy",
			discover: discoverAntigravity,
			Args:     []string{"acp"}, VersionArgs: []string{"--version"}, Source: "builtin",
			SupportsSteer: true, Attribution: agentdv1.AttributionTier_ATTRIBUTION_TIER_OPAQUE,
		},
		{
			ID: "kimi", DisplayName: "Kimi CLI (ACP)", Executable: "kimi",
			discover: discoverKimi,
			Args:     []string{"acp"}, VersionArgs: []string{"--version"}, Source: "builtin",
			SupportsSteer: false, Attribution: agentdv1.AttributionTier_ATTRIBUTION_TIER_OPAQUE,
		},
		{
			ID: "grok", DisplayName: "Grok CLI (ACP)", Executable: "grok",
			discover: discoverGrok,
			Args:     []string{"agent", "stdio"}, VersionArgs: []string{"--version"}, Source: "builtin",
			SupportsSteer: true, Attribution: agentdv1.AttributionTier_ATTRIBUTION_TIER_NESTED,
		},
		{
			ID: "dsh", DisplayName: "DeepSeek Harness (ACP)", Executable: "dsh",
			Args: []string{"--profile", "acp"}, VersionArgs: []string{"--version"}, Source: "builtin",
			discover: discoverDSH, Attribution: agentdv1.AttributionTier_ATTRIBUTION_TIER_OPAQUE,
		},
		{
			ID: "devin", DisplayName: "Devin CLI (ACP)", Executable: "devin",
			Args: []string{"acp"}, VersionArgs: []string{"--version"}, Source: "builtin",
			SupportsSteer: false, Attribution: agentdv1.AttributionTier_ATTRIBUTION_TIER_OPAQUE,
		},
		{
			ID: "codebuddy", DisplayName: "CodeBuddy (ACP)", Executable: "codebuddy",
			Args: []string{"acp"}, VersionArgs: []string{"--version"}, Source: "builtin",
			SupportsSteer: false, Attribution: agentdv1.AttributionTier_ATTRIBUTION_TIER_OPAQUE,
		},
		{
			ID: "gemini", DisplayName: "Gemini CLI (ACP)", Executable: "gemini",
			discover: discoverGemini,
			Args:     []string{"--acp"}, VersionArgs: []string{"--version"}, Source: "builtin",
			SupportsSteer: false, Attribution: agentdv1.AttributionTier_ATTRIBUTION_TIER_OPAQUE,
		},
		{
			ID: "qwen", DisplayName: "Qwen Code (ACP)", Executable: "qwen",
			Args: []string{"--acp"}, VersionArgs: []string{"--version"}, Source: "builtin",
			SupportsSteer: false, Attribution: agentdv1.AttributionTier_ATTRIBUTION_TIER_OPAQUE,
		},
	}
}

// SpecFromManifest converts a declarative YAML RuntimeManifest into an ACP Spec.
func SpecFromManifest(m config.RuntimeManifest) Spec {
	tier := agentdv1.AttributionTier_ATTRIBUTION_TIER_OPAQUE
	switch strings.ToLower(m.Spec.Capabilities.AttributionTier) {
	case "none":
		tier = agentdv1.AttributionTier_ATTRIBUTION_TIER_NONE
	case "attributed":
		tier = agentdv1.AttributionTier_ATTRIBUTION_TIER_ATTRIBUTED
	case "nested":
		tier = agentdv1.AttributionTier_ATTRIBUTION_TIER_NESTED
	}
	name := m.Metadata.DisplayName
	if name == "" {
		name = m.Metadata.ID
	}
	vArgs := m.Spec.VersionArgs
	if len(vArgs) == 0 {
		vArgs = []string{"--version"}
	}
	return Spec{
		ID:             m.Metadata.ID,
		DisplayName:    name,
		Executable:     m.Spec.Executable,
		Args:           m.Spec.Args,
		VersionArgs:    vArgs,
		Source:         "manifest",
		EnvAllowlist:   append([]string(nil), m.Spec.EnvAllowlist...),
		SupportsResume: m.Spec.Capabilities.SupportsResume,
		SupportsSteer:  m.Spec.Capabilities.SupportsSteer,
		Attribution:    tier,
	}
}

// Driver drives any Agent Client Protocol (ACP) CLI using the Apache-2.0
// github.com/coder/acp-go-sdk over an isolated stdio subprocess.
type Driver struct {
	spec Spec
}

func New(spec Spec) *Driver {
	return &Driver{spec: spec}
}

func (d *Driver) ID() string                      { return d.spec.ID }
func (d *Driver) Family() agentdv1.ProtocolFamily { return agentdv1.ProtocolFamily_PROTOCOL_FAMILY_ACP }
func (d *Driver) Source() string                  { return d.spec.Source }

func (d *Driver) Probe(ctx context.Context, level agentdv1.ProbeLevel) (*agentdv1.RuntimeDescriptor, error) {
	path, err := exec.LookPath(d.spec.Executable)
	installed := err == nil
	ver := ""
	if installed {
		ver = d.probeVersion(ctx, path)
	}
	desc := &agentdv1.RuntimeDescriptor{
		RuntimeId:      d.spec.ID,
		DisplayName:    d.spec.DisplayName,
		ProtocolFamily: d.Family(),
		Installed:      installed,
		Version:        ver,
		ExecutablePath: path,
		Capabilities:   d.capabilities(),
		Source:         d.spec.Source,
		AuthState:      agentdv1.RuntimeAuthState_RUNTIME_AUTH_STATE_NOT_PROBED,
		ProbedAt:       timestamppb.Now(),
	}
	if installed && (level == agentdv1.ProbeLevel_PROBE_LEVEL_ACCOUNT || level == agentdv1.ProbeLevel_PROBE_LEVEL_MODELS) {
		native := d.probeNative(ctx, path, level)
		d.probeInitialize(ctx, path, level, desc)
		native.apply(desc)
	}
	if d.spec.Source == "manifest" {
		desc.Capabilities.SupportsResume = d.spec.SupportsResume
	}
	return desc, nil
}

func (d *Driver) OpenSession(ctx context.Context, req spi.OpenRequest) (spi.RuntimeSession, error) {
	if req.Spec == nil {
		return nil, errors.New("run spec is required")
	}
	handle := acpsdk.SessionId(strings.TrimSpace(req.Spec.GetNativeSessionHandle()))
	fork := req.Spec.GetForkSession()
	if fork && handle == "" {
		return nil, errors.New("native_session_handle is required for ACP fork_session")
	}
	if req.Spec.GetUserConfigurationMode() == "exclude" {
		return nil, fmt.Errorf("unsupported option user_configuration=exclude on ACP runtime %s", d.spec.ID)
	}
	servers, err := mcpServers(req)
	if err != nil {
		return nil, err
	}
	binPath, err := exec.LookPath(d.spec.Executable)
	if err != nil {
		return nil, fmt.Errorf("acp runtime %s executable %q not found: %w", d.spec.ID, d.spec.Executable, err)
	}
	cwd, err := filepath.Abs(req.ResolvedWorkdir)
	if err != nil {
		return nil, fmt.Errorf("resolve ACP workdir: %w", err)
	}

	hostQuestions := req.Spec.GetUserQuestionsMode() == "host"
	cmd := exec.CommandContext(context.WithoutCancel(ctx), binPath, d.spec.Args...)
	cmd.Dir = cwd
	cmd.Env = d.filterEnvironment(cmd.Environ())
	env, err := spi.MergeRunEnvironment(cmd.Environ(), req.Spec)
	if err != nil {
		return nil, err
	}
	provider, err := d.configureProvider(req)
	if err != nil {
		return nil, err
	}
	if env != nil {
		cmd.Env = env
	}
	if len(provider.env) != 0 {
		cmd.Env = append(cmd.Environ(), provider.env...)
	}
	nativeID := handle
	if fork {
		nativeID = ""
	}
	sess, runCtx, err := startSession(cmd, nativeID, hostQuestions, provider.dir, req.Spec)
	if err != nil {
		_ = os.RemoveAll(provider.dir)
		return nil, err
	}
	opened := false
	defer func() {
		if !opened {
			sess.Close(context.Background(), true)
		}
	}()

	var clientCaps acpsdk.ClientCapabilities
	if hostQuestions {
		clientCaps.Elicitation = &acpsdk.ElicitationCapabilities{
			Form: &acpsdk.ElicitationFormCapabilities{},
			Url:  &acpsdk.ElicitationUrlCapabilities{},
		}
	}
	init, err := sess.conn.Initialize(ctx, acpsdk.InitializeRequest{
		ProtocolVersion:    acpsdk.ProtocolVersionNumber,
		ClientInfo:         &acpsdk.Implementation{Name: "agentd", Version: "0.2.0"},
		ClientCapabilities: clientCaps,
	})
	if err != nil {
		return nil, fmt.Errorf("acp initialize: %w", safeRPCError(err))
	}

	caps := d.capabilities()
	agent := init.AgentCapabilities
	applySessionCapabilities(caps, agent)
	caps.SupportsResume = agent.LoadSession || agent.SessionCapabilities.Resume != nil
	caps.SupportsSteer = advertisesSteering(init)
	caps.SupportsUserQuestions = hostQuestions
	caps.SupportsMcpHttp = agent.McpCapabilities.Http
	if !caps.GetSupportsMcpHttp() {
		compatible := servers[:0]
		for i, server := range servers {
			if server.Http != nil {
				if req.Spec.GetMcpServers()[i].GetOptional() {
					continue
				}
				return nil, fmt.Errorf("ACP agent does not support HTTP MCP server %q", server.Http.Name)
			}
			compatible = append(compatible, server)
		}
		servers = compatible
	}

	prompt, parts := req.Spec.GetPrompt(), req.Spec.GetInputParts()
	hasInput := strings.TrimSpace(prompt) != "" || len(parts) != 0
	var input promptInput
	if hasInput {
		input, err = newPromptInput(req.Spec.GetInputId(), req.Spec.GetSender(), prompt, parts, agent.PromptCapabilities.Image)
		if err != nil {
			return nil, fmt.Errorf("unsupported option: %w", err)
		}
	}

	var options []acpsdk.SessionConfigOption
	if fork {
		nativeID, options, err = forkNativeSession(ctx, sess.conn, handle, cwd, servers, caps.GetSupportsFork())
	} else {
		nativeID, options, err = openNativeSession(ctx, sess.conn, handle, cwd, servers, agent)
	}
	if err != nil {
		return nil, err
	}
	if nativeID == "" {
		return nil, errors.New("ACP agent returned an empty session ID")
	}

	options, err = selectSessionModel(ctx, sess.conn, nativeID, req.Spec.GetModel(), provider.model, options)
	if err != nil {
		return nil, err
	}

	if effort := strings.TrimSpace(req.Spec.GetReasoningEffort()); d.spec.ID == "dsh" && effort != "" {
		if err := selectSessionEffort(ctx, sess.conn, nativeID, effort, options); err != nil {
			return nil, err
		}
	}

	sess.mu.Lock()
	defer sess.mu.Unlock()
	if sess.closing || disconnected(sess.conn.Done()) {
		return nil, errors.New("ACP process exited during session initialization")
	}
	sess.instructions = req.Spec.GetSystemInstructions()
	if skills := req.Skills.PromptSection(); skills != "" {
		if sess.instructions != "" {
			sess.instructions += "\n\n"
		}
		sess.instructions += skills
	}
	sess.nativeID = nativeID
	sess.caps = caps
	sess.imageSupported = caps.GetSupportsImageInput()
	sess.controlLocked(&agentdv1.ControlEvent{
		Kind:         agentdv1.ControlEventKind_CONTROL_EVENT_KIND_SESSION_OPENED,
		Capabilities: proto.CloneOf(caps),
		RunState:     agentdv1.RunState_RUN_STATE_RUNNING,
	})
	if !proto.Equal(caps, d.capabilities()) {
		sess.capabilitiesUpdatedLocked()
	}
	if hasInput {
		sess.enqueueLocked(input)
	}
	sess.lifecycle.Add(1)
	go sess.runPrompts(runCtx)
	opened = true
	return sess, nil
}

func openNativeSession(ctx context.Context, conn *acpsdk.ClientSideConnection, handle acpsdk.SessionId, cwd string, servers []acpsdk.McpServer, caps acpsdk.AgentCapabilities) (acpsdk.SessionId, []acpsdk.SessionConfigOption, error) {
	if handle == "" {
		resp, err := conn.NewSession(ctx, acpsdk.NewSessionRequest{Cwd: cwd, McpServers: servers})
		if err != nil {
			return "", nil, fmt.Errorf("acp new session: %w", safeRPCError(err))
		}
		return resp.SessionId, resp.ConfigOptions, nil
	}

	if caps.SessionCapabilities.Resume != nil {
		resp, err := conn.ResumeSession(ctx, acpsdk.ResumeSessionRequest{SessionId: handle, Cwd: cwd, McpServers: servers})
		if err == nil {
			return handle, resp.ConfigOptions, nil
		}
		if !caps.LoadSession || !rpcErrorCode(err, -32601) {
			return "", nil, fmt.Errorf("acp resume session: %w", safeRPCError(err))
		}
	}
	if caps.LoadSession {
		resp, err := conn.LoadSession(ctx, acpsdk.LoadSessionRequest{SessionId: handle, Cwd: cwd, McpServers: servers})
		if err != nil {
			return "", nil, fmt.Errorf("acp load session: %w", safeRPCError(err))
		}
		return handle, resp.ConfigOptions, nil
	}
	return "", nil, errors.New("ACP agent does not advertise session resume or load")
}

const steeringMethod = "_session/steering"

func advertisesSteering(init acpsdk.InitializeResponse, sessionHints ...acpsdk.Meta) bool {
	metadata := []acpsdk.Meta{init.AgentCapabilities.SessionCapabilities.Meta, init.AgentCapabilities.Meta, init.Meta}
	for _, meta := range append(metadata, sessionHints...) {
		for _, key := range []string{steeringMethod, "steering", "supportsSteer"} {
			raw := meta[key]
			if len(raw) == 0 {
				continue
			}
			var supported *bool
			if json.Unmarshal(raw, &supported) == nil && supported != nil {
				return *supported
			}
			var capability struct {
				Supported *bool `json:"supported"`
			}
			if json.Unmarshal(raw, &capability) == nil && capability.Supported != nil {
				return *capability.Supported
			}
		}
	}
	return false
}

func rpcErrorCode(err error, code int) bool {
	var rpcErr *acpsdk.RequestError
	return errors.As(err, &rpcErr) && rpcErr.Code == code
}

// Remote error data can repeat request parameters, including MCP credentials.
// Keep the machine-readable code when an error crosses the driver SPI.
func safeRPCError(err error) error {
	var requestErr *acpsdk.RequestError
	if errors.As(err, &requestErr) {
		return acpsdk.NewRequestError(requestErr.Code, "ACP request failed", nil)
	}
	return err
}

func (d *Driver) capabilities() *agentdv1.RuntimeCapabilities {
	return &agentdv1.RuntimeCapabilities{
		SupportsResume:        d.spec.Source != "manifest" || d.spec.SupportsResume,
		SupportsSteer:         d.spec.SupportsSteer,
		SupportsWithdraw:      true,
		DurableNativeQueue:    false,
		SupportsCompact:       false,
		SupportsUserQuestions: false,
		SupportsMcpHttp:       true,
		SupportsMcpStdio:      true,
		AttributionTier:       d.spec.Attribution,
		RefusedOptions: map[string]string{
			"user_configuration_exclude": "ACP runtimes do not guarantee isolated user-config exclusion without altering HOME.",
		},
	}
}

func (d *Driver) probeVersion(ctx context.Context, path string) string {
	args := d.spec.VersionArgs
	if len(args) == 0 {
		args = []string{"--version"}
	}
	pctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	cmd := exec.CommandContext(pctx, path, args...)
	cmd.Env = d.filterEnvironment(cmd.Environ())
	procgroup.Configure(cmd)
	cmd.Cancel = func() error {
		procgroup.Terminate(cmd, 250*time.Millisecond)
		return nil
	}
	cmd.WaitDelay = 500 * time.Millisecond
	out, err := cmd.CombinedOutput()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(strings.Split(strings.TrimSpace(string(out)), "\n")[0])
}
