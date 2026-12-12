package codex

import (
	"cmp"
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
func (d *Driver) Source() string { return "builtin" }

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
	if err != nil {
		return desc, nil
	}

	versionCtx, cancelVersion := context.WithTimeout(ctx, 3*time.Second)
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
	modelsProbe := level == agentdv1.ProbeLevel_PROBE_LEVEL_MODELS
	if level != agentdv1.ProbeLevel_PROBE_LEVEL_ACCOUNT && !modelsProbe {
		return desc, nil
	}

	startupCtx, cancelStartup := context.WithTimeout(ctx, 12*time.Second)
	defer cancelStartup()
	desc.AuthState = agentdv1.RuntimeAuthState_RUNTIME_AUTH_STATE_PROBE_FAILED
	s, err := d.spawn(context.WithoutCancel(startupCtx), path, spi.OpenRequest{}, nil, "")
	if err != nil {
		desc.ProbeError = "could not start Codex account probe"
		return desc, nil
	}
	defer s.Close(context.Background(), true)
	if err := s.initialize(startupCtx); err != nil {
		desc.ProbeError = "Codex initialize handshake failed"
		return desc, nil
	}
	cancelStartup()
	var account *struct {
		probeRateLimits
		Account *struct {
			Type  string `json:"type"`
			Email string `json:"email"`
		} `json:"account"`
		RequiresAuth *bool           `json:"requiresOpenaiAuth"`
		QuotaWindows json.RawMessage `json:"quotaWindows"`
	}
	accountCtx, cancelAccount := context.WithTimeout(ctx, 10*time.Second)
	accountErr := s.call(accountCtx, "account/read", struct {
		RefreshToken bool `json:"refreshToken"`
	}{}, &account)
	cancelAccount()
	if accountErr != nil || account == nil {
		desc.ProbeError = "Codex account/read failed"
		if d.probeNativeLogin(ctx, path) {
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
	var catalogDefault string
	if modelsProbe {
		modelsCtx, cancelModels := context.WithTimeout(ctx, 6*time.Second)
		desc.Models, catalogDefault = s.probeModels(modelsCtx)
		cancelModels()
		var config struct {
			Config struct {
				Model         string `json:"model"`
				ContextWindow int64  `json:"model_context_window"`
			} `json:"config"`
		}
		// The user's configured selection takes precedence over the catalog default.
		configBudget := 2 * time.Second
		if deadline, ok := ctx.Deadline(); ok {
			configBudget = min(configBudget, time.Until(deadline)-2*cleanupGrace)
		}
		configCtx, cancelConfig := context.WithTimeout(ctx, configBudget)
		var selected string
		if configBudget > 0 && s.call(configCtx, "config/read", struct{}{}, &config) == nil {
			selected = strings.TrimSpace(config.Config.Model)
		}
		cancelConfig()
		if selected != "" && config.Config.ContextWindow > 0 {
			for _, model := range desc.Models {
				if model.Id == selected {
					model.ContextWindow = config.Config.ContextWindow
				}
			}
		}
		runtimes.SetProbeDefaultModel(desc, cmp.Or(selected, catalogDefault))
	}
	// During a short inventory check a slow optional RPC would cause the
	// registry to discard the already verified account and model catalog.
	const quotaBudget = 3 * time.Second
	deadline, bounded := ctx.Deadline()
	if desc.Authenticated && len(desc.QuotaWindows) == 0 && (!modelsProbe || !bounded || time.Until(deadline) >= quotaBudget+2*cleanupGrace) {
		quotaCtx, cancelQuota := context.WithTimeout(ctx, quotaBudget)
		var limits probeRateLimits
		if s.call(quotaCtx, "account/rateLimits/read", struct{}{}, &limits) == nil {
			desc.QuotaWindows = limits.windows()
		}
		cancelQuota()
	}
	return desc, nil
}

// Native login status reads local credentials independently of the account RPC.
func (d *Driver) probeNativeLogin(ctx context.Context, path string) bool {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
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

func (s *session) probeModels(ctx context.Context) ([]*agentdv1.ModelDescriptor, string) {
	var models []*agentdv1.ModelDescriptor
	var defaultID string
	cursor := ""
	seen := map[string]bool{"": true}
	for range 16 {
		var page struct {
			Data []struct {
				runtimes.ModelContextLimit
				ID          string `json:"id"`
				Model       string `json:"model"`
				DisplayName string `json:"displayName"`
				IsDefault   bool   `json:"isDefault"`
				Efforts     []struct {
					Effort string `json:"reasoningEffort"`
				} `json:"supportedReasoningEfforts"`
			} `json:"data"`
			NextCursor string `json:"nextCursor"`
		}
		err := s.call(ctx, "model/list", struct {
			Cursor string `json:"cursor,omitempty"`
		}{cursor}, &page)
		if err != nil {
			break
		}
		for _, entry := range page.Data {
			id := cmp.Or(entry.Model, entry.ID)
			if id == "" {
				continue
			}
			if entry.IsDefault {
				defaultID = id
			}
			model := &agentdv1.ModelDescriptor{Id: id, DisplayName: entry.DisplayName, ContextWindow: entry.ContextTokens()}
			for _, effort := range entry.Efforts {
				model.ReasoningEfforts = append(model.ReasoningEfforts, effort.Effort)
			}
			models = append(models, model)
		}
		cursor = page.NextCursor
		if seen[cursor] {
			break
		}
		seen[cursor] = true
	}
	return models, defaultID
}

func (d *Driver) OpenSession(ctx context.Context, req spi.OpenRequest) (spi.RuntimeSession, error) {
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
	path, err := exec.LookPath(d.executable)
	if err != nil {
		return nil, fmt.Errorf("find codex executable: %w", err)
	}
	if req.SessionStoreDir == "" {
		req.SessionStoreDir = d.sessionStoreDir
	}
	launch, err := configureProvider(req, &params)
	if err != nil {
		return nil, err
	}
	s, err := d.spawn(context.WithoutCancel(ctx), path, req, append(env, launch.env...), launch.tempDir, launch.args...)
	if err != nil {
		_ = os.RemoveAll(launch.tempDir)
		return nil, err
	}
	openCtx, cancel := context.WithTimeout(ctx, rpcTimeout)
	defer cancel()
	if err := s.open(openCtx, params, initial, spec.GetForkSession(), spec.GetMcpServers(), launch.managed); err != nil {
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

func (s *session) open(ctx context.Context, params threadParams, input delivery, fork bool, servers []*agentdv1.McpServerSpec, managed bool) error {
	if err := s.initialize(ctx); err != nil {
		return err
	}
	candidates := s.eligibleMCPRegistrations(ctx, params.Cwd, servers)
	method := "thread/start"
	if fork {
		method = "thread/fork"
	} else if params.ThreadID != "" {
		method = "thread/resume"
	}
	var result struct {
		Thread            threadInfo `json:"thread"`
		Model             string     `json:"model"`
		ModelProvider     string     `json:"modelProvider"`
		ApprovalsReviewer string     `json:"approvalsReviewer"`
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
	if params.ApprovalsReviewer != "" && result.ApprovalsReviewer != params.ApprovalsReviewer {
		return &spi.StartupError{Code: agentdv1.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION,
			Message: "Codex did not confirm approvalsReviewer=user for host approval routing"}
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
	}
	if params.ModelProvider != "" {
		s.providerID = params.ModelProvider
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
	_, err := s.startTurn(ctx, turn, input)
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
		SupportedApprovalModes: spi.CallbackApprovalModes(), SupportsMcpAllowedTools: true,
		SupportsResume: true, SupportsSteer: true, SupportsWithdraw: true, SupportsUserQuestions: true, SupportsCompact: true,
		SupportsFork: true, SupportsSessionList: true, SupportsImageInput: true,
		SupportsMcpHttp: true, SupportsMcpStdio: true, AttributionTier: agentdv1.AttributionTier_ATTRIBUTION_TIER_NESTED,
		RefusedOptions: map[string]string{
			"user_configuration_exclude": excludeUnsupported,
		},
	}
}

type threadParams struct {
	ThreadID          string                     `json:"threadId,omitempty"`
	Model             string                     `json:"model,omitempty"`
	ModelProvider     string                     `json:"modelProvider,omitempty"`
	Cwd               string                     `json:"cwd,omitempty"`
	BaseInstructions  string                     `json:"baseInstructions,omitempty"`
	ApprovalPolicy    string                     `json:"approvalPolicy,omitempty"`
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
	params := threadParams{
		ThreadID: spec.GetNativeSessionHandle(), Model: spec.GetModel(), Cwd: req.ResolvedWorkdir,
		BaseInstructions: spec.GetSystemInstructions(), ExcludeTurns: spec.GetNativeSessionHandle() != "",
	}
	if skills := req.Skills.PromptSection(); skills != "" {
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
