package codex

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"sort"
	"strings"
	"time"

	"agentd.dev/agentd/internal/procgroup"
	"agentd.dev/agentd/internal/runtimes"
	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var _ spi.RuntimeDriver = (*Driver)(nil)

// Driver runs an isolated Codex app-server for each session.
type Driver struct {
	executable      string
	sessionStoreDir string
	// Prefix arguments let protocol tests run the Go test binary directly.
	prefixArgs []string
}

func New(executable string) *Driver {
	return NewWithSessionStore(executable, "")
}

// NewWithSessionStore shares a profile's native session directory between
// OpenSession and ListSessions, which has no OpenRequest of its own.
func NewWithSessionStore(executable, sessionStoreDir string) *Driver {
	if strings.TrimSpace(executable) == "" {
		executable = "codex"
	}
	return &Driver{executable: executable, sessionStoreDir: sessionStoreDir}
}

func (d *Driver) ID() string { return "codex" }
func (d *Driver) Family() agentdv1.ProtocolFamily {
	return agentdv1.ProtocolFamily_PROTOCOL_FAMILY_CODEX
}
func (d *Driver) Source() string                 { return "builtin" }
func (d *Driver) SupportsSandboxExecution() bool { return true }

func (d *Driver) args(args ...string) []string {
	return append(append([]string(nil), d.prefixArgs...), args...)
}

func (d *Driver) Probe(ctx context.Context, level agentdv1.ProbeLevel) (*agentdv1.RuntimeDescriptor, error) {
	path, err := exec.LookPath(d.executable)
	desc := &agentdv1.RuntimeDescriptor{
		RuntimeId: d.ID(), DisplayName: "Codex (app-server)", ProtocolFamily: d.Family(),
		Installed: err == nil, ExecutablePath: path, Capabilities: defaultCapabilities(), Source: d.Source(),
		AuthState: agentdv1.RuntimeAuthState_RUNTIME_AUTH_STATE_NOT_PROBED, ProbedAt: timestamppb.Now(),
	}
	runtimes.SetCatalog(desc, agentdv1.ModelCatalogState_MODEL_CATALOG_STATE_NOT_PROBED, 0)
	if err != nil {
		return desc, nil
	}
	modelsProbe := level == agentdv1.ProbeLevel_PROBE_LEVEL_MODELS
	if deadline, ok := ctx.Deadline(); ok && (modelsProbe || level == agentdv1.ProbeLevel_PROBE_LEVEL_ACCOUNT) {
		// Leave a bounded window to reap the process before the caller drops
		// the descriptor. Very short probes still get most of their budget.
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, deadline.Add(-min(2*cleanupGrace, max(0, time.Until(deadline)/4))))
		defer cancel()
	}
	versionCtx, cancelVersion := probeStep(ctx, 3*time.Second, modelsProbe)
	cmd := exec.CommandContext(versionCtx, path, d.args("--version")...)
	procgroup.Configure(cmd)
	cmd.Cancel = func() error {
		procgroup.Terminate(cmd, cleanupGrace)
		return nil
	}
	cmd.WaitDelay = cleanupGrace
	if out, err := cmd.Output(); err == nil {
		desc.Version = strings.TrimSpace(strings.SplitN(string(out), "\n", 2)[0])
	}
	cancelVersion()
	if level != agentdv1.ProbeLevel_PROBE_LEVEL_ACCOUNT && !modelsProbe {
		// Gate local cache previews behind explicit catalog-only intent so
		// default LOCAL probes sent to heartbeats or remote control planes
		// never disclose the user's native Codex cache.
		if level == agentdv1.ProbeLevel_PROBE_LEVEL_LOCAL && spi.CatalogOnly(ctx) && ctx.Err() == nil {
			applyLocalModelPreview(desc, time.Now())
		}
		return desc, nil
	}

	startupCtx, cancelStartup := context.WithTimeout(ctx, 12*time.Second)
	defer cancelStartup()
	desc.AuthState = agentdv1.RuntimeAuthState_RUNTIME_AUTH_STATE_PROBE_FAILED
	handshakeFailed := func(err error) {
		if !modelsProbe {
			return
		}
		issue := agentdv1.ModelCatalogIssue_MODEL_CATALOG_ISSUE_HANDSHAKE_FAILED
		if errors.Is(err, context.DeadlineExceeded) {
			issue = agentdv1.ModelCatalogIssue_MODEL_CATALOG_ISSUE_TIMEOUT
		}
		runtimes.SetCatalog(desc, agentdv1.ModelCatalogState_MODEL_CATALOG_STATE_FAILED, issue)
	}
	if err := startupCtx.Err(); err != nil {
		desc.ProbeError = "Codex account probe interrupted"
		handshakeFailed(err)
		return desc, nil
	}
	s, err := d.spawn(context.WithoutCancel(startupCtx), path, spi.OpenRequest{}, nil, "")
	if err != nil {
		desc.ProbeError = "could not start Codex account probe"
		handshakeFailed(err)
		return desc, nil
	}
	defer s.Close(context.Background(), true)
	if err := s.initialize(startupCtx); err != nil {
		desc.ProbeError = "Codex initialize handshake failed"
		handshakeFailed(err)
		return desc, nil
	}
	cancelStartup()
	if modelsProbe && spi.CatalogOnly(ctx) {
		desc.AuthState = agentdv1.RuntimeAuthState_RUNTIME_AUTH_STATE_NOT_PROBED
		s.readCatalog(ctx, desc)
		return desc, nil
	}
	var account *struct {
		probeRateLimits
		Account *struct {
			Type  string `json:"type"`
			Email string `json:"email"`
		} `json:"account"`
		RequiresAuth *bool           `json:"requiresOpenaiAuth"`
		QuotaWindows json.RawMessage `json:"quotaWindows"`
	}
	accountCtx, cancelAccount := probeStep(ctx, 10*time.Second, modelsProbe)
	accountErr := s.call(accountCtx, "account/read", struct {
		RefreshToken bool `json:"refreshToken"`
	}{}, &account)
	cancelAccount()
	// An absent account without an explicit login requirement does not
	// establish that a previously authenticated user has signed out.
	if accountErr != nil || account == nil || (account.Account == nil && account.RequiresAuth == nil) {
		desc.ProbeError = "Codex account/read failed"
		if ctx.Err() == nil && d.probeNativeLogin(ctx, path, modelsProbe) {
			runtimes.SetProbeAuthentication(desc, true)
		}
	} else {
		runtimes.SetProbeAuthentication(desc, account.Account != nil || (account.RequiresAuth != nil && !*account.RequiresAuth))
		desc.QuotaWindows = probeQuotaWindows(account.QuotaWindows)
		if len(desc.QuotaWindows) == 0 {
			desc.QuotaWindows = account.windows()
		}
		if account.Account != nil {
			desc.AccountLabel = account.Account.Type
			if account.Account.Email != "" {
				desc.AccountLabel = account.Account.Email
			}
		}
	}
	if modelsProbe {
		s.readCatalog(ctx, desc)
	}
	// During a short inventory check a slow optional RPC would cause the
	// registry to discard the already verified account and model catalog.
	const quotaBudget = 3 * time.Second
	deadline, bounded := ctx.Deadline()
	if desc.Authenticated && len(desc.QuotaWindows) == 0 && ctx.Err() == nil && (!bounded || time.Until(deadline) >= quotaBudget) {
		quotaCtx, cancelQuota := context.WithTimeout(ctx, quotaBudget)
		var limits probeRateLimits
		if s.call(quotaCtx, "account/rateLimits/read", struct{}{}, &limits) == nil {
			desc.QuotaWindows = limits.windows()
		}
		cancelQuota()
	}
	return desc, nil
}

// Keep time for model/list if a version or account check stalls during
// a short reconnect. The per-step caps still apply to unbounded callers.
func probeStep(ctx context.Context, limit time.Duration, modelsPending bool) (context.Context, context.CancelFunc) {
	if deadline, ok := ctx.Deadline(); ok && modelsPending {
		limit = min(limit, time.Until(deadline)/2)
	}
	return context.WithTimeout(ctx, limit)
}

// Native login status reads local credentials independently of the account RPC.
func (d *Driver) probeNativeLogin(ctx context.Context, path string, modelsPending bool) bool {
	ctx, cancel := probeStep(ctx, 2*time.Second, modelsPending)
	defer cancel()
	cmd := exec.CommandContext(ctx, path, d.args("login", "status")...)
	procgroup.Configure(cmd)
	cmd.Cancel = func() error {
		procgroup.Terminate(cmd, cleanupGrace)
		return nil
	}
	cmd.WaitDelay = cleanupGrace
	out, err := cmd.CombinedOutput()
	if err != nil {
		return false
	}
	for line := range strings.SplitSeq(string(out), "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), "Logged in using ") {
			return true
		}
	}
	return false
}

func (d *Driver) OpenSession(ctx context.Context, req spi.OpenRequest) (spi.RuntimeSession, error) {
	return d.openSession(ctx, req, nil)
}

func (d *Driver) openSession(ctx context.Context, req spi.OpenRequest, prepared *preparedProcess) (spi.RuntimeSession, error) {
	env, params, err := sessionConfig(req)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	spec := req.Spec
	var initial delivery
	if spec.GetPrompt() != "" || len(spec.GetInputParts()) != 0 {
		initial, err = newDelivery("", spec.GetInputId(), spec.GetSender(), spec.GetPrompt(), spec.GetInputParts())
		if err != nil {
			return nil, &spi.StartupError{Code: agentdv1.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, Message: err.Error()}
		}
	}
	path := d.executable
	if req.Sandbox == nil {
		path, err = exec.LookPath(d.executable)
		if err != nil {
			return nil, fmt.Errorf("find codex executable: %w", err)
		}
	}
	if req.SessionStoreDir == "" {
		req.SessionStoreDir = d.sessionStoreDir
	}
	launch, err := configureProvider(req, &params)
	if err != nil {
		return nil, err
	}
	var s *session
	if prepared != nil {
		if launch.managed || launch.tempDir != "" || len(launch.args) > 0 {
			_ = os.RemoveAll(launch.tempDir)
			return nil, spi.ErrWarmUnavailable
		}
		if err := prepared.bind(req, path, append(env, launch.env...)); err != nil {
			return nil, err
		}
		s = prepared.session
	} else {
		s, err = d.spawn(context.WithoutCancel(ctx), path, req, append(env, launch.env...), launch.tempDir, launch.args...)
		if err != nil {
			_ = os.RemoveAll(launch.tempDir)
			return nil, err
		}
	}
	openCtx, cancel := context.WithTimeout(ctx, rpcTimeout)
	defer cancel()
	if err := s.open(openCtx, params, initial, spec.GetForkSession(), spec.GetMcpServers(), launch.managed, prepared != nil); err != nil {
		s.Close(context.Background(), true)
		var rejected *rpcError
		if errors.As(err, &rejected) {
			const fallback = agentdv1.FailureCode_FAILURE_CODE_INTERNAL
			failure := classifyCodexError(rejected.Message, rejected.Code, fallback, rejected.Data)
			if failure.GetCode() != fallback {
				return nil, &spi.StartupError{Code: failure.GetCode(), Message: "Codex request failed during startup"}
			}
		}
		return nil, err
	}
	return s, nil
}

func (s *session) open(ctx context.Context, params threadParams, input delivery, fork bool, servers []*agentdv1.McpServerSpec, managed, initialized bool) error {
	if !initialized {
		if err := s.initialize(ctx); err != nil {
			return err
		}
	}
	candidates := s.eligibleMCPRegistrations(ctx, params.Cwd, servers)
	method := "thread/start"
	if fork {
		method = "thread/fork"
	} else if params.ThreadID != "" {
		method = "thread/resume"
	}
	var result struct {
		Thread threadInfo `json:"thread"`
		workspaceConfirmation
		Model             string `json:"model"`
		ModelProvider     string `json:"modelProvider"`
		ApprovalsReviewer string `json:"approvalsReviewer"`
	}
	if err := s.call(ctx, method, params, &result); err != nil {
		var rejected *rpcError
		if errors.As(err, &rejected) {
			if fork && rejected.Code == -32601 {
				return &spi.StartupError{Code: agentdv1.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, Message: "Codex server does not support thread/fork"}
			}
			if method == "thread/resume" && explicitResumeRejection(rejected) {
				return &spi.StartupError{Code: agentdv1.FailureCode_FAILURE_CODE_RESUME_REJECTED, Message: "Codex thread could not be resumed"}
			}
		}
		return err
	}
	if result.Thread.ID == "" {
		return fmt.Errorf("codex %s response did not contain a thread ID", method)
	}
	if params.Sandbox == "workspace-write" && !result.confirmed(params) {
		return &spi.StartupError{Code: agentdv1.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION,
			Message: "Codex did not confirm workspace-write for the selected working directory"}
	}
	if params.ApprovalsReviewer != "" && result.ApprovalsReviewer != params.ApprovalsReviewer {
		return &spi.StartupError{Code: agentdv1.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION,
			Message: "Codex did not confirm approvalsReviewer=user for host approval routing"}
	}
	if params.LastTurnID != "" {
		// Older app-servers can ignore new JSON fields. Never dispatch the
		// prompt until the new thread independently confirms the selected tail.
		query := struct {
			ThreadID      string `json:"threadId"`
			Limit         int    `json:"limit"`
			SortDirection string `json:"sortDirection"`
			ItemsView     string `json:"itemsView"`
		}{result.Thread.ID, 1, "desc", "notLoaded"}
		var tail struct {
			Data []struct {
				ID string `json:"id"`
			} `json:"data"`
		}
		if result.Thread.ID == params.ThreadID || s.call(ctx, "thread/turns/list", query, &tail) != nil || len(tail.Data) != 1 || tail.Data[0].ID != params.LastTurnID {
			return &spi.StartupError{Code: agentdv1.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, Message: "Codex did not confirm the requested fork_anchor"}
		}
	}
	verified := s.verifyMCPRegistrations(ctx, result.Thread.ID, candidates)
	s.mu.Lock()
	s.lockedMCP, s.managed = verified, managed
	s.emitLocked(recordLocation{}, &agentdv1.ControlEvent{
		Kind:     agentdv1.ControlEventKind_CONTROL_EVENT_KIND_SESSION_OPENED,
		RunState: agentdv1.RunState_RUN_STATE_RUNNING, Capabilities: s.EffectiveCapabilities(),
	})
	if params.Model != "" {
		s.modelID = params.Model
		s.modelExplicit = true
	}
	if params.ModelProvider != "" {
		s.providerID = params.ModelProvider
		s.customProvider = params.ModelProvider
	}
	if result.Model != "" {
		s.modelID = result.Model
	}
	if result.ModelProvider != "" {
		s.providerID = result.ModelProvider
	}
	if len(input.items) == 0 {
		s.mu.Unlock()
		return nil
	}
	if s.busyLocked() {
		s.queue = append(s.queue, input)
		s.mu.Unlock()
		return nil
	}
	turn := s.reserveLocked()
	s.mu.Unlock()
	_, err := s.startTurn(ctx, turn, input, nil)
	return err
}

func explicitResumeRejection(err *rpcError) bool {
	message := strings.ToLower(err.Message)
	for _, phrase := range []string{
		"invalid session id", "invalid thread id", "no rollout", "thread not found",
		"session not found", "no such thread", "could not be resumed", "cannot resume", "resume rejected",
	} {
		if strings.Contains(message, phrase) {
			return true
		}
	}
	return false
}

const excludeUnsupported = "This version of Codex app-server has no supported startup mode that disables all user configuration sources while preserving the same session storage view."

func defaultCapabilities() *agentdv1.RuntimeCapabilities {
	return &agentdv1.RuntimeCapabilities{
		SupportedApprovalModes: spi.CallbackApprovalModes(), SupportsMcpAllowedTools: true, SupportsWorkspaceWrite: true,
		SupportsResume: true, SupportsSteer: true, SupportsWithdraw: true, SupportsUserQuestions: true, SupportsCompact: true,
		SupportsFork: true, SupportsForkAnchor: true, SupportsSessionList: true, SupportsImageInput: true, SupportsPriority: true,
		SupportsMcpHttp: true, SupportsMcpStdio: true, AttributionTier: agentdv1.AttributionTier_ATTRIBUTION_TIER_NESTED,
		RefusedOptions: map[string]string{
			"user_configuration_exclude": excludeUnsupported,
		},
	}
}

type threadParams struct {
	LastTurnID        string                     `json:"lastTurnId,omitempty"`
	ThreadID          string                     `json:"threadId,omitempty"`
	Model             string                     `json:"model,omitempty"`
	ModelProvider     string                     `json:"modelProvider,omitempty"`
	Cwd               string                     `json:"cwd,omitempty"`
	BaseInstructions  string                     `json:"baseInstructions,omitempty"`
	ApprovalPolicy    string                     `json:"approvalPolicy,omitempty"`
	Sandbox           string                     `json:"sandbox,omitempty"`
	ApprovalsReviewer string                     `json:"approvalsReviewer,omitempty"`
	ExcludeTurns      bool                       `json:"excludeTurns,omitempty"`
	Config            map[string]json.RawMessage `json:"config,omitempty"`
}

type mcpConfig struct {
	URL            string            `json:"url,omitempty"`
	Command        string            `json:"command,omitempty"`
	Args           []string          `json:"args,omitempty"`
	Env            map[string]string `json:"env,omitempty"`
	BearerTokenEnv string            `json:"bearer_token_env_var,omitempty"`
	EnabledTools   []string          `json:"enabled_tools,omitempty"`
}

func sessionConfig(req spi.OpenRequest) ([]string, threadParams, error) {
	spec := req.Spec
	if spec == nil {
		return nil, threadParams{}, errors.New("run spec is required")
	}
	if spec.GetForkAnchor() != "" && (!spec.GetForkSession() || strings.TrimSpace(spec.GetForkAnchor()) == "") {
		return nil, threadParams{}, &spi.StartupError{Code: agentdv1.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, Message: "Codex requires fork_session and a nonempty turn ID for fork_anchor"}
	}
	if spec.GetForkSession() && strings.TrimSpace(spec.GetNativeSessionHandle()) == "" {
		return nil, threadParams{}, errors.New("native_session_handle is required for Codex fork_session")
	}
	switch spec.GetUserConfigurationMode() {
	case "", "include":
	case "exclude":
		return nil, threadParams{}, &spi.StartupError{Code: agentdv1.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, Message: "user_configuration=exclude: " + excludeUnsupported}
	default:
		return nil, threadParams{}, &spi.StartupError{Code: agentdv1.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, Message: fmt.Sprintf("unsupported option user_configuration=%q on codex", spec.GetUserConfigurationMode())}
	}
	cwd := req.ResolvedWorkdir
	if req.Sandbox != nil {
		cwd = req.Sandbox.Workdir()
	}
	params := threadParams{
		ThreadID: spec.GetNativeSessionHandle(), LastTurnID: spec.GetForkAnchor(), Model: spec.GetModel(), Cwd: cwd,
		BaseInstructions: spec.GetSystemInstructions(), ExcludeTurns: spec.GetNativeSessionHandle() != "",
	}
	if skills := runtimes.SandboxSkillsPrompt(req); skills != "" {
		if params.BaseInstructions != "" {
			params.BaseInstructions += "\n\n"
		}
		params.BaseInstructions += skills
	}
	switch spi.EffectiveUserQuestionsMode(spec) {
	case "", "unattended":
	case "host":
		params.ApprovalPolicy = "on-request"
	default:
		return nil, threadParams{}, &spi.StartupError{Code: agentdv1.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, Message: fmt.Sprintf("unsupported option user_questions_mode=%q on codex", spec.GetUserQuestionsMode())}
	}

	switch spec.GetApprovalMode() {
	case "auto":
		params.ApprovalPolicy = "never"
	case "ask", "unattended", "auto_safe":
		params.ApprovalPolicy = "on-request"
	}

	if params.ApprovalPolicy == "on-request" {
		params.ApprovalsReviewer = "user"
	}

	env := make(map[string]string)
	register := func(value string) {
		if req.Host != nil && value != "" {
			req.Host.RegisterSecret(value)
		}
	}
	for _, values := range []map[string]string{spec.GetWorkspace().GetEnvVars(), spec.GetRunCredentials()} {
		for key, value := range values {
			if key == "" || strings.ContainsAny(key, "=\x00") || strings.ContainsRune(value, 0) {
				return nil, threadParams{}, errors.New("invalid codex environment entry")
			}
			if strings.EqualFold(key, "CODEX_HOME") || strings.EqualFold(key, "CODEX_SQLITE_HOME") {
				return nil, threadParams{}, &spi.StartupError{Code: agentdv1.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION,
					Message: "set Codex storage environment on the daemon to share the same session source with ListSessions"}
			}
			env[key] = value
			register(value)
		}
	}
	for _, key := range []string{"OPENAI_API_KEY", "CODEX_API_KEY"} {
		if _, overridden := env[key]; !overridden {
			register(os.Getenv(key))
		}
	}

	servers := make(map[string]mcpConfig, len(spec.GetMcpServers()))
	for i, server := range spec.GetMcpServers() {
		name := server.GetName()
		if strings.TrimSpace(name) == "" {
			return nil, threadParams{}, errors.New("codex MCP server name is required")
		}
		if _, exists := servers[name]; exists {
			return nil, threadParams{}, fmt.Errorf("duplicate codex MCP server %q", name)
		}
		conf := mcpConfig{EnabledTools: server.GetAllowedTools()}
		switch server.GetTransport() {
		case "http":
			conf.URL = server.GetEndpoint()
			if conf.URL == "" || server.GetCommand() != "" || len(server.GetArgs()) != 0 || len(server.GetEnv()) != 0 {
				return nil, threadParams{}, fmt.Errorf("invalid HTTP MCP configuration for codex server %q", name)
			}
			if token := server.GetBearerToken(); token != "" {
				if strings.ContainsRune(token, 0) {
					return nil, threadParams{}, errors.New("invalid codex MCP bearer token")
				}
				key := fmt.Sprintf("AGENTD_CODEX_MCP_TOKEN_%d", i)
				for {
					_, supplied := env[key]
					if _, inherited := os.LookupEnv(key); !supplied && !inherited {
						break
					}
					key += "_"
				}
				env[key], conf.BearerTokenEnv = token, key
				register(token)
			}
		case "stdio":
			if server.GetCommand() == "" || server.GetEndpoint() != "" || server.GetBearerToken() != "" {
				return nil, threadParams{}, fmt.Errorf("invalid stdio MCP configuration for codex server %q", name)
			}
			conf.Command, conf.Args, conf.Env = server.GetCommand(), server.GetArgs(), server.GetEnv()
			for _, value := range conf.Env {
				register(value)
			}
		default:
			return nil, threadParams{}, fmt.Errorf("unsupported codex MCP transport %q", server.GetTransport())
		}
		servers[name] = conf
	}
	if len(servers) != 0 {
		data, err := json.Marshal(servers)
		if err != nil {
			return nil, threadParams{}, fmt.Errorf("encode codex MCP configuration: %w", err)
		}
		params.Config = map[string]json.RawMessage{"mcp_servers": data}
	}
	if spec.GetRequireWorkspaceWrite() {
		if err := params.requestWorkspaceWrite(); err != nil {
			return nil, threadParams{}, err
		}
	} else if req.Sandbox != nil && params.Sandbox == "" {
		// The outer isolated container enforces filesystem, user, capability,
		// and resource boundaries; Codex's nested bubblewrap/Landlock sandbox
		// cannot create user namespaces under --cap-drop=ALL/no-new-privileges.
		// Because "on-request" only prompts on sandbox escapes, non-"auto"
		// policies must use "untrusted" so untrusted shell/file actions still
		// route through host approval callbacks.
		params.Sandbox = "danger-full-access"
		if params.ApprovalPolicy == "on-request" {
			params.ApprovalPolicy = "untrusted"
		}
	}
	keys := make([]string, 0, len(env))
	for key := range env {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	entries := make([]string, 0, len(keys))
	for _, key := range keys {
		entries = append(entries, key+"="+env[key])
	}
	return entries, params, nil
}
