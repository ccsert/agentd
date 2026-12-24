package acp

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strings"
	"time"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/runtimes"
	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	acpsdk "github.com/coder/acp-go-sdk"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var _ spi.RuntimeDriver = (*Driver)(nil)

const sessionStartupTimeout = 30 * time.Second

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
	DisableMCP     bool
	SupportsResume bool
	SupportsSteer  bool
	Attribution    agentdv1.AttributionTier
	discover       nativeDiscovery
	catalog        func(nativeProbe) discovery
}

// BuiltinPresets returns the built-in ACP-family runtimes supported out of the box.
func BuiltinPresets() []Spec {
	return []Spec{
		{
			ID: "opencode", DisplayName: "OpenCode (ACP)", Executable: "opencode",
			discover: discoverOpenCode, catalog: discoverOpenCodeModels,
			Args: []string{"acp"}, VersionArgs: []string{"--version"}, Source: "builtin",
			SupportsSteer: true, Attribution: agentdv1.AttributionTier_ATTRIBUTION_TIER_NESTED,
		},
		{
			ID: "antigravity", DisplayName: "Antigravity (ACP)", Executable: "agy",
			discover: discoverAntigravity, catalog: discoverAntigravityModels,
			Args: []string{"acp"}, VersionArgs: []string{"--version"}, Source: "builtin",
			Attribution: agentdv1.AttributionTier_ATTRIBUTION_TIER_OPAQUE,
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
			Attribution: agentdv1.AttributionTier_ATTRIBUTION_TIER_NESTED,
		},
		{
			ID: "dsh", DisplayName: "DeepSeek Harness (ACP)", Executable: "dsh",
			Args: []string{"--profile", "acp"}, VersionArgs: []string{"--version"}, Source: "builtin",
			discover: discoverDSH, catalog: func(probe nativeProbe) discovery { return discoverDSH(probe, true) },
			Attribution: agentdv1.AttributionTier_ATTRIBUTION_TIER_OPAQUE,
		},
		{
			ID: "devin", DisplayName: "Devin CLI (ACP)", Executable: "devin",
			Args: []string{"acp"}, VersionArgs: []string{"--version"}, Source: "builtin",
			SupportsSteer: false, Attribution: agentdv1.AttributionTier_ATTRIBUTION_TIER_OPAQUE,
		},
		{
			ID: "codebuddy", DisplayName: "CodeBuddy (ACP)", Executable: "codebuddy",
			Args: []string{"--acp"}, VersionArgs: []string{"--version"}, Source: "builtin",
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
		DisableMCP:     m.Spec.Capabilities.DisableMCP,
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
func (d *Driver) SupportsSandboxExecution() bool  { return true }

func (d *Driver) Probe(ctx context.Context, level agentdv1.ProbeLevel) (*agentdv1.RuntimeDescriptor, error) {
	// Short probes still need time to tear down the subprocess group and
	// drain its pipes before the caller's deadline.
	if deadline, ok := ctx.Deadline(); ok {
		reserve := min(250*time.Millisecond, time.Until(deadline)/4)
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, deadline.Add(-reserve))
		defer cancel()
	}
	path, err := exec.LookPath(d.spec.Executable)
	installed := err == nil
	deep := level == agentdv1.ProbeLevel_PROBE_LEVEL_ACCOUNT || level == agentdv1.ProbeLevel_PROBE_LEVEL_MODELS
	ver := ""
	if installed {
		versionCtx := ctx
		if deadline, ok := ctx.Deadline(); ok && deep {
			var cancel context.CancelFunc
			versionCtx, cancel = context.WithTimeout(ctx, time.Until(deadline)/4)
			defer cancel()
		}
		ver = d.probeVersion(versionCtx, path)
	}
	desc := &agentdv1.RuntimeDescriptor{
		RuntimeId:         d.spec.ID,
		DisplayName:       d.spec.DisplayName,
		ProtocolFamily:    d.Family(),
		Installed:         installed,
		Version:           ver,
		ExecutablePath:    path,
		Capabilities:      d.capabilities(),
		Source:            d.spec.Source,
		AuthState:         agentdv1.RuntimeAuthState_RUNTIME_AUTH_STATE_NOT_PROBED,
		ModelCatalogState: agentdv1.ModelCatalogState_MODEL_CATALOG_STATE_NOT_PROBED,
		ProbedAt:          timestamppb.Now(),
	}
	if installed && deep {
		if spi.CatalogOnly(ctx) && level == agentdv1.ProbeLevel_PROBE_LEVEL_MODELS && d.spec.catalog != nil {
			// Native listing avoids an extra handshake and credential subprocesses.
			native := d.probeNative(ctx, path, level)
			// Antigravity catalog-only probes must not fall back to a slow ACP handshake.
			if len(native.models) == 0 && d.spec.ID != "antigravity" {
				d.probeInitialize(ctx, path, level, desc)
			}
			native.apply(desc)
		} else {
			d.probeInitialize(ctx, path, level, desc)
			d.probeNative(ctx, path, level).apply(desc)
		}
	}
	if d.spec.Source == "manifest" {
		desc.Capabilities.SupportsResume = d.spec.SupportsResume
	}
	return desc, nil
}

func (d *Driver) OpenSession(ctx context.Context, req spi.OpenRequest) (spi.RuntimeSession, error) {
	return d.openSession(ctx, req, nil)
}

func (d *Driver) openSession(ctx context.Context, req spi.OpenRequest, prepared *preparedProcess) (spi.RuntimeSession, error) {
	if req.Spec == nil {
		return nil, errors.New("run spec is required")
	}
	handle := acpsdk.SessionId(strings.TrimSpace(req.Spec.GetNativeSessionHandle()))
	fork := req.Spec.GetForkSession()
	if fork && handle == "" {
		return nil, errors.New("native_session_handle is required for ACP fork_session")
	}
	if req.Spec.GetUserConfigurationMode() == "exclude" {
		return nil, unsupportedSelection(refuseUserConfigExclude)
	}
	if d.spec.DisableMCP && len(req.Spec.GetMcpServers()) > 0 {
		for _, server := range req.Spec.GetMcpServers() {
			if !server.GetOptional() {
				return nil, unsupportedSelection("MCP disabled by runtime manifest")
			}
		}
		req.Spec = proto.CloneOf(req.Spec)
		req.Spec.McpServers = nil
	}
	servers, err := mcpServers(req)
	if err != nil {
		return nil, err
	}
	var binPath, cwd string
	if req.Sandbox != nil {
		binPath = d.spec.Executable
		cwd = req.Sandbox.Workdir()
	} else {
		binPath, err = exec.LookPath(d.spec.Executable)
		if err != nil {
			return nil, fmt.Errorf("acp runtime %s executable %q not found: %w", d.spec.ID, d.spec.Executable, err)
		}
		cwd, err = d.sessionWorkdir(req.ResolvedWorkdir)
		if err != nil {
			return nil, fmt.Errorf("resolve ACP workdir: %w", err)
		}
	}

	hostQuestions := spi.EffectiveUserQuestionsMode(req.Spec) == "host"
	var version string
	if d.spec.ID == "opencode" && req.Sandbox == nil {
		version = d.probeVersion(ctx, binPath)
	}
	provider, err := d.configureProvider(req, version)
	if err != nil {
		return nil, err
	}
	nativeID := handle
	if fork {
		nativeID = ""
	}
	var sess *acpSession
	var runCtx context.Context
	var init handshake
	if req.Sandbox != nil {
		sess, runCtx, err = d.startSandbox(ctx, req, binPath, cwd, nativeID, hostQuestions, provider)
		if err != nil {
			_ = os.RemoveAll(provider.dir)
			return nil, err
		}
	} else {
		cmd := exec.CommandContext(context.WithoutCancel(ctx), binPath, d.spec.Args...)
		cmd.Dir = cwd
		cmd.Env = d.filterEnvironment(cmd.Environ())
		env, err := spi.MergeRunEnvironment(cmd.Environ(), req.Spec)
		if err != nil {
			_ = os.RemoveAll(provider.dir)
			return nil, err
		}
		if env != nil {
			cmd.Env = env
		}
		if len(provider.env) != 0 {
			cmd.Env = append(cmd.Environ(), provider.env...)
		}
		if prepared != nil {
			if !hostQuestions || handle != "" || fork || binPath != prepared.path || env != nil || len(servers) != 0 || provider.dir != "" || len(provider.env) != 0 {
				_ = os.RemoveAll(provider.dir)
				return nil, spi.ErrWarmUnavailable
			}
			if err := prepared.bind(req.Spec); err != nil {
				return nil, err
			}
			sess, init = prepared.session, prepared.init
		} else {
			if d.dshProfile() && env == nil && provider.dir == "" && len(provider.env) == 0 {
				dir, dirErr := runtimes.PreparationDir(req.ScratchDir)
				if dirErr == nil {
					args, launchErr := d.dshArgs(ctx, binPath, dir, dshStart)
					if launchErr == nil {
						cmd.Args = append([]string{binPath}, args...)
						provider.dir = dir
					} else {
						_ = os.RemoveAll(dir)
					}
				}
			}
			sess, runCtx, err = startSession(cmd, nativeID, hostQuestions, provider.dir, req.Spec)
			if err != nil {
				_ = os.RemoveAll(provider.dir)
				return nil, err
			}
		}
	}
	opened := false
	defer func() {
		if !opened {
			sess.Close(context.Background(), true)
		}
	}()

	ctx, cancel := context.WithTimeout(ctx, sessionStartupTimeout)
	defer cancel()
	if prepared == nil {
		clientCaps := d.clientCapabilities(version, hostQuestions)
		if clientCaps != nil && clientCaps.Meta[openCodeChildUpdates] != nil {
			sess.mu.Lock()
			sess.openCodeChildren = true
			sess.mu.Unlock()
		}
		init, err = sess.conn.Initialize(ctx, "0.2.0", clientCaps)
		if err != nil {
			return nil, sessionStartupError("initialize", err)
		}
	}
	caps := d.capabilities()
	agent := init.AgentCapabilities
	d.applyHandshake(caps, init)
	caps.SupportsUserQuestions = hostQuestions
	if !caps.GetSupportsMcpHttp() {
		compatible := servers[:0]
		for i, server := range servers {
			if server.Http != nil {
				if req.Spec.GetMcpServers()[i].GetOptional() {
					continue
				}
				return nil, undeclaredCapability("HTTP MCP servers")
			}
			compatible = append(compatible, server)
		}
		servers = compatible
	}

	if d.spec.ID == "opencode" && req.Spec.GetApprovalMode() == "ask" && caps.GetSupportsMcpHttp() {
		servers, err = sess.guardOpenCodeTools(ctx, req, servers)
		if err != nil {
			return nil, err
		}
	}
	prompt, parts := req.Spec.GetPrompt(), req.Spec.GetInputParts()
	hasInput := strings.TrimSpace(prompt) != "" || len(parts) != 0
	var input promptInput
	if hasInput {
		input, err = newPromptInput(req.Spec.GetInputId(), req.Spec.GetSender(), prompt, parts, agent.PromptCapabilities.Image)
		if err != nil {
			return nil, unsupportedSelection(err.Error())
		}
	}

	var setup sessionSetup
	if fork {
		setup, err = forkNativeSession(ctx, sess.conn, handle, cwd, servers, caps.GetSupportsFork())
	} else {
		setup, err = openNativeSession(ctx, sess.conn, handle, cwd, servers, agent)
	}
	nativeID = setup.id
	if err != nil {
		return nil, err
	}
	if nativeID == "" {
		return nil, errors.New("ACP agent returned an empty session ID")
	}

	options, err := selectSessionModel(ctx, sess.conn, setup, req.Spec.GetModel(), provider.model)
	if err != nil {
		return nil, err
	}

	if effort := strings.TrimSpace(req.Spec.GetReasoningEffort()); d.spec.ID == "dsh" && effort != "" {
		options, err = selectSessionEffort(ctx, sess.conn, nativeID, effort, options)
		if err != nil {
			return nil, err
		}
	}

	sess.mu.Lock()
	defer sess.mu.Unlock()
	if sess.closing || disconnected(sess.conn.Done()) {
		return nil, &spi.StartupError{Code: agentdv1.FailureCode_FAILURE_CODE_PROCESS_CRASHED,
			Message: "ACP process exited during session initialization"}
	}
	sess.setup = setup
	sess.setup.options = slices.Clone(options)
	if req.Spec.GetModel() != "" && setup.models != nil && modelSelector(options) == nil {
		models := *setup.models
		models.Current = req.Spec.GetModel()
		sess.setup.models = &models
	}
	sess.dshModelSwitch = d.isDSHPreset()
	sess.instructions = req.Spec.GetSystemInstructions()
	for _, section := range []string{runtimes.SandboxSkillsPrompt(req), d.toolInstructions(version, servers)} {
		if section == "" {
			continue
		}
		if sess.instructions != "" {
			sess.instructions += "\n\n"
		}
		sess.instructions += section
	}
	sess.nativeID = nativeID
	sess.caps = caps
	// Only servers accepted by the negotiated transport can be trusted.
	permissionSpec := proto.CloneOf(req.Spec)
	if !caps.GetSupportsMcpHttp() {
		permissionSpec.McpServers = slices.DeleteFunc(permissionSpec.McpServers, func(server *agentdv1.McpServerSpec) bool { return server.GetTransport() == "http" })
	}
	sess.lockedTools = spi.NewLockedMCPToolPolicy(permissionSpec)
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
	if prepared == nil {
		sess.lifecycle.Add(1)
		go sess.runPrompts(runCtx)
	}
	opened = true
	return sess, nil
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

const (
	refuseUserConfigExclude = "The generic ACP driver has not implemented per-run user configuration isolation (user_configuration_mode=exclude)"
	refuseMCPAllowedTools   = "The ACP MCP projection cannot enforce allowed_tools"
	refuseProviderHeaders   = "This ACP provider adapter has not implemented model_provider.headers"
)

func (d *Driver) capabilities() *agentdv1.RuntimeCapabilities {
	caps := &agentdv1.RuntimeCapabilities{
		SupportedApprovalModes: spi.CallbackApprovalModes(),
		SupportsResume:         d.spec.Source != "manifest" || d.spec.SupportsResume,
		SupportsSteer:          d.spec.SupportsSteer,
		SupportsWithdraw:       true,
		DurableNativeQueue:     false,
		SupportsCompact:        false,
		SupportsUserQuestions:  false,
		SupportsMcpHttp:        !d.spec.DisableMCP,
		SupportsMcpStdio:       !d.spec.DisableMCP,
		AttributionTier:        d.spec.Attribution,
		RefusedOptions: map[string]string{
			"user_configuration_exclude": refuseUserConfigExclude,
			"mcp_allowed_tools":          refuseMCPAllowedTools,
		},
	}
	if d.spec.ID != "opencode" {
		caps.RefusedOptions["model_provider_headers"] = refuseProviderHeaders
	}
	return caps
}

func (d *Driver) probeVersion(ctx context.Context, path string) string {
	args := d.spec.VersionArgs
	if len(args) == 0 {
		args = []string{"--version"}
	}
	pctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	cmd := exec.CommandContext(pctx, path, args...)
	cmd.Env = d.probeEnvironment(cmd.Environ())
	out := runProbeCommand(pctx, cmd).raw
	return strings.TrimSpace(strings.Split(strings.TrimSpace(string(out)), "\n")[0])
}
