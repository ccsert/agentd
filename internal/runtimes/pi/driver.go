package pi

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strings"
	"time"

	"agentd.dev/agentd/internal/procgroup"
	"agentd.dev/agentd/internal/runtimes"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/google/uuid"
)

const rpcTimeout = 5 * time.Second

var _ spi.RuntimeDriver = (*Driver)(nil)

// Driver starts one Pi RPC process per session.
type Driver struct {
	executable      string
	sessionStoreDir string
	prefixArgs      []string // Lets protocol tests launch a Go helper without a shell.
}

func New(executable string) *Driver {
	return NewWithSessionStore(executable, "")
}

func NewWithSessionStore(executable, sessionStoreDir string) *Driver {
	if executable == "" {
		executable = "pi"
	}
	return &Driver{executable: executable, sessionStoreDir: sessionStoreDir}
}

func (d *Driver) ID() string                     { return "pi" }
func (d *Driver) Family() pb.ProtocolFamily      { return pb.ProtocolFamily_PROTOCOL_FAMILY_PI }
func (d *Driver) Source() string                 { return "builtin" }
func (d *Driver) SupportsSandboxExecution() bool { return true }

func capabilities() *pb.RuntimeCapabilities {
	return &pb.RuntimeCapabilities{
		SupportedApprovalModes: spi.CallbackApprovalModes(),
		SupportsResume:         true, SupportsSteer: true, SupportsCompact: true,
		SupportsLiveEffort: true, SupportsFork: true, SupportsSessionList: true, SupportsImageInput: true,
		SupportsUserQuestions: true, SupportsMcpHttp: true, SupportsMcpStdio: true,
		SupportsMcpAllowedTools: true, SupportsUserConfigExclude: true,
		AttributionTier: pb.AttributionTier_ATTRIBUTION_TIER_OPAQUE,
		RefusedOptions: map[string]string{
			"withdraw":          "The Pi driver has no per-input withdrawal implementation",
			"mcp_transport_sse": "Pi only supports stdio and Streamable HTTP MCP transports",
			"approval_with_user_configuration_include": "Pi user extensions can bypass managed approval and MCP policies",
		},
	}
}

func (d *Driver) command(ctx context.Context, path string, args ...string) *exec.Cmd {
	argv := append(append([]string(nil), d.prefixArgs...), args...)
	cmd := exec.CommandContext(ctx, path, argv...)
	procgroup.Configure(cmd)
	return cmd
}

func (d *Driver) OpenSession(ctx context.Context, req spi.OpenRequest) (spi.RuntimeSession, error) {
	spec := req.Spec
	if spec == nil {
		return nil, errors.New("Pi run spec is required")
	}
	managed, err := managedRun(spec)
	if err != nil {
		return nil, err
	}
	input, err := newInput(spec.GetInputId(), spec.GetSender(), spec.GetPrompt(), spec.GetInputParts())
	if err != nil {
		return nil, err
	}
	env, err := runEnvironment(req)
	if err != nil {
		return nil, err
	}
	args := []string{"--mode", "rpc"}
	store := req.SessionStoreDir
	if store == "" {
		store = d.sessionStoreDir
	}
	dir, err := profileSessionDir(store)
	if err != nil {
		return nil, fmt.Errorf("resolve Pi session directory: %w", err)
	}
	workdir := req.ResolvedWorkdir
	if req.Sandbox != nil {
		workdir = req.Sandbox.Workdir()
	}
	if dir != "" {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return nil, fmt.Errorf("create Pi session directory: %w", err)
		}
		sessionDirArg := dir
		if req.Sandbox != nil {
			mapped, err := runtimes.MapSandboxPath(req.Sandbox, spi.SandboxStagingSession, dir)
			if err != nil {
				return nil, err
			}
			sessionDirArg = mapped
		}
		args = append(args, "--session-dir", sessionDirArg)
	}
	handle := spec.GetNativeSessionHandle()
	if spec.GetForkSession() && (handle == "" || dir == "") {
		return nil, unsupported("Pi fork_session requires a source handle in the profile session directory")
	}
	var forkSource string
	if handle != "" {
		lookupHandle := handle
		if req.Sandbox != nil && strings.HasPrefix(handle, "/") {
			mappedHost, err := runtimes.ResolveSandboxPathToHost(req.Sandbox, spi.SandboxStagingSession, handle)
			if err != nil {
				return nil, fmt.Errorf("validate Pi session handle: %w", err)
			}
			lookupHandle = mappedHost
		}
		source, err := sourceSession(dir, workdir, lookupHandle)
		if err != nil {
			return nil, fmt.Errorf("validate Pi session handle: %w", err)
		}
		sourceArg := source
		if req.Sandbox != nil {
			mapped, err := runtimes.MapSandboxPath(req.Sandbox, spi.SandboxStagingSession, source)
			if err != nil {
				return nil, err
			}
			sourceArg = mapped
		}
		flag := "--session"
		if spec.GetForkSession() {
			flag, forkSource = "--fork", source
		}
		args = append(args, flag, sourceArg)
	}
	provider, err := configureProvider(req)
	if err != nil {
		return nil, err
	}
	configDir := provider.dir
	started := false
	defer func() {
		if !started {
			_ = os.RemoveAll(configDir)
		}
	}()
	env = append(env, provider.env...)
	var policy managedPolicy
	if managed {
		if configDir == "" {
			configDir, err = newConfigDir(req.ScratchDir)
			if err != nil {
				return nil, err
			}
		}
		var managedArgs, managedEnv []string
		policy, managedArgs, managedEnv, err = setupManaged(req, configDir, provider.env)
		if err != nil {
			return nil, err
		}
		env = append(env, managedEnv...)
		args = append(args, managedArgs...)
	}
	if provider.id != "" {
		args = append(args, "--provider", provider.id)
	}
	if req.Skills != nil {
		for _, skill := range req.Skills.Skills {
			skillDir := skill.Dir
			if req.Sandbox != nil {
				mapped, err := runtimes.MapSandboxPath(req.Sandbox, spi.SandboxStagingSkills, skill.Dir)
				if err != nil {
					return nil, err
				}
				skillDir = mapped
			}
			args = append(args, "--skill", skillDir)
		}
	}
	for _, option := range []struct{ flag, value string }{
		{"--model", provider.model}, {"--append-system-prompt", spec.GetSystemInstructions()},
		{"--thinking", spec.GetReasoningEffort()},
	} {
		if option.value != "" {
			args = append(args, option.flag, option.value)
		}
	}

	ctx, cancel := context.WithTimeout(ctx, rpcTimeout)
	defer cancel()
	s, err := d.spawn(ctx, d.executable, req, env, configDir, policy, true, args...)
	if err != nil {
		return nil, err
	}
	started = true
	if err := s.open(ctx, input, forkSource, workdir, req.Sandbox); err != nil {
		s.Close(context.Background(), true)
		return nil, err
	}
	return s, nil
}

func unsupported(message string) error {
	return &spi.StartupError{Code: pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, Message: message}
}

func runEnvironment(req spi.OpenRequest) ([]string, error) {
	var env []string
	for _, values := range []map[string]string{req.Spec.GetWorkspace().GetEnvVars(), req.Spec.GetRunCredentials()} {
		for key, value := range values {
			if key == "" || strings.ContainsAny(key, "=\x00") || strings.ContainsRune(value, 0) {
				return nil, errors.New("invalid Pi environment entry")
			}
			env = append(env, key+"="+value)
			if req.Host != nil && value != "" {
				req.Host.RegisterSecret(value)
			}
		}
	}
	if req.Host != nil {
		for _, entry := range os.Environ() {
			key, value, _ := strings.Cut(entry, "=")
			if value != "" && (strings.HasSuffix(key, "_API_KEY") || strings.HasSuffix(key, "_AUTH_TOKEN") || key == "GITHUB_TOKEN" || key == "GH_TOKEN") {
				req.Host.RegisterSecret(value)
			}
		}
	}
	return env, nil
}

func (d *Driver) spawn(ctx context.Context, path string, req spi.OpenRequest, env []string, configDir string, policy managedPolicy, recording bool, args ...string) (*session, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if req.Sandbox != nil {
		return d.spawnSandbox(ctx, path, req, env, configDir, policy, recording, args...)
	}
	// The opening request can finish while the run remains active.
	processCtx, cancelProcess := context.WithCancel(context.WithoutCancel(ctx))
	cmd := d.command(processCtx, path, args...)
	cmd.Dir = req.ResolvedWorkdir
	cmd.Env = append(cmd.Environ(), env...)
	if policy.Token != "" {
		cmd.Env = slices.DeleteFunc(cmd.Env, func(entry string) bool {
			key, _, _ := strings.Cut(entry, "=")
			switch strings.ToUpper(key) {
			case "NODE_OPTIONS", "NODE_PATH", "LD_PRELOAD", "LD_AUDIT", "DYLD_INSERT_LIBRARIES", "PI_CODING_AGENT_SESSION_DIR", "PATH":
				return true
			}
			return false
		})
		// Resolve the CLI's shebang with the daemon's trusted PATH.
		cmd.Env = append(cmd.Env, "PATH="+os.Getenv("PATH"))
	}
	childIn, stdin, err := os.Pipe()
	if err != nil {
		cancelProcess()
		return nil, fmt.Errorf("open Pi RPC stdin: %w", err)
	}
	defer childIn.Close()
	stdout, childOut, err := os.Pipe()
	if err != nil {
		stdin.Close()
		cancelProcess()
		return nil, fmt.Errorf("open Pi RPC stdout: %w", err)
	}
	defer childOut.Close()
	cmd.Stdin, cmd.Stdout = childIn, childOut
	stderr := runtimes.CaptureStderr(cmd, cleanupGrace)
	if err := cmd.Start(); err != nil {
		stdin.Close()
		stdout.Close()
		cancelProcess()
		return nil, fmt.Errorf("start Pi RPC: %w", err)
	}
	if err := procgroup.Assign(cmd); err != nil {
		stdin.Close()
		stdout.Close()
		procgroup.Terminate(cmd, 0)
		_ = cmd.Wait()
		cancelProcess()
		return nil, fmt.Errorf("isolate Pi process tree: %w", err)
	}

	s := &session{
		streamID: uuid.NewString(), sessionID: req.Spec.GetSessionId(), runID: req.Spec.GetRunId(),
		diagnostics: runtimes.NewDiagnosticScrubber(req.Spec), stderr: stderr,
		model:     modelInfo{ID: req.Spec.GetModel(), Provider: req.Spec.GetModelProvider().GetProviderId()},
		recording: recording, events: make(chan *pb.RecordEnvelope, eventBuffer+2),
		writes: make(chan request, 1), gate: make(chan struct{}, 1), calls: make(map[string]rpcCall),
		stop: make(chan struct{}), done: make(chan struct{}),
		policy: policy, ready: make(chan struct{}), pending: make(map[string]*pendingInteraction),
		nativeDialogs: make(map[string]string), interactionTTL: time.Duration(req.Spec.GetInteractionTimeoutSeconds()) * time.Second,
		hostManagesDeadlines: req.HostManagesInteractionDeadlines,
	}
	exited, readDone := make(chan struct{}), make(chan struct{})
	s.workers.Go(func() {
		defer close(exited)
		_ = cmd.Wait()
	})
	s.workers.Go(func() {
		defer close(readDone)
		defer stdout.Close()
		s.readLoop(stdout)
	})
	s.workers.Go(func() { s.writeLoop(stdin) })
	s.lifecycle.Go(func() {
		defer cancelProcess()
		s.supervise(cmd, stdin, stdout, exited, readDone, configDir)
	})
	return s, nil
}

func (s *session) supervise(cmd *exec.Cmd, stdin, stdout *os.File, exited, readDone <-chan struct{}, configDir string) {
	defer close(s.done)
	select {
	case <-s.stop:
	case <-readDone:
		s.fail("Pi RPC stdout closed before the session completed")
	case <-exited:
		// Drain the exiting process, even if a descendant still owns stdout.
		timer := time.NewTimer(cleanupGrace)
		select {
		case <-s.stop:
		case <-readDone:
		case <-timer.C:
		}
		timer.Stop()
		s.fail("Pi RPC process exited before the session completed")
	}
	_ = stdin.Close()
	grace := cleanupGrace
	if s.force {
		grace = 0
	}
	s.cleanup = procgroup.Terminate(cmd, grace)
	timer := time.NewTimer(cleanupGrace)
	select {
	case <-readDone:
	case <-timer.C:
		_ = stdout.Close()
	}
	timer.Stop()
	s.workers.Wait()
	if s.cleanup != pb.CleanupState_CLEANUP_STATE_CONFIRMED {
		s.cleanup = procgroup.Terminate(cmd, 0)
	}
	if err := os.RemoveAll(configDir); err != nil && s.cleanup == pb.CleanupState_CLEANUP_STATE_CONFIRMED {
		s.cleanup = pb.CleanupState_CLEANUP_STATE_UNKNOWN
	}
	s.finish()
}
