package pi

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"agentd.dev/agentd/internal/procgroup"
	"agentd.dev/agentd/internal/runtimes"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const rpcTimeout = 5 * time.Second

var _ spi.RuntimeDriver = (*Driver)(nil)

// Driver starts one Pi RPC process per session.
type Driver struct {
	executable string
	prefixArgs []string // Lets protocol tests launch a Go helper without a shell.
}

func New(executable string) *Driver {
	if executable == "" {
		executable = "pi"
	}
	return &Driver{executable: executable}
}

func (d *Driver) ID() string                { return "pi" }
func (d *Driver) Family() pb.ProtocolFamily { return pb.ProtocolFamily_PROTOCOL_FAMILY_PI }
func (d *Driver) Source() string            { return "builtin" }

func capabilities() *pb.RuntimeCapabilities {
	return &pb.RuntimeCapabilities{
		SupportsResume: true, SupportsSteer: true, SupportsCompact: true,
		SupportsImageInput: true,
		AttributionTier:    pb.AttributionTier_ATTRIBUTION_TIER_OPAQUE,
		RefusedOptions: map[string]string{
			"fork_session":               "Pi RPC does not support fork_session",
			"mcp_servers":                "Pi RPC does not support injecting MCP servers",
			"user_questions_mode_host":   "Pi runtime does not support host-mediated questions",
			"user_configuration_exclude": "Pi RPC cannot exclude all user configuration",
		},
	}
}

func (d *Driver) command(ctx context.Context, path string, args ...string) *exec.Cmd {
	argv := append(append([]string(nil), d.prefixArgs...), args...)
	cmd := exec.CommandContext(ctx, path, argv...)
	procgroup.Configure(cmd)
	return cmd
}

func (d *Driver) Probe(ctx context.Context, level pb.ProbeLevel) (*pb.RuntimeDescriptor, error) {
	path, err := exec.LookPath(d.executable)
	desc := &pb.RuntimeDescriptor{
		RuntimeId: d.ID(), DisplayName: "Pi (RPC)", ProtocolFamily: d.Family(), Source: d.Source(),
		Installed: err == nil, ExecutablePath: path, Capabilities: capabilities(),
		AuthState: pb.RuntimeAuthState_RUNTIME_AUTH_STATE_NOT_PROBED, ProbedAt: timestamppb.Now(),
	}
	if err != nil {
		return desc, nil
	}
	desc.Version = d.probeVersion(ctx, path)
	if level != pb.ProbeLevel_PROBE_LEVEL_ACCOUNT && level != pb.ProbeLevel_PROBE_LEVEL_MODELS {
		return desc, nil
	}

	ctx, cancel := context.WithTimeout(ctx, rpcTimeout)
	defer cancel()
	s, err := d.spawn(ctx, path, spi.OpenRequest{}, nil, "", false, "--mode", "rpc", "--no-session")
	if err != nil {
		desc.AuthState = pb.RuntimeAuthState_RUNTIME_AUTH_STATE_PROBE_FAILED
		desc.ProbeError = "could not start Pi account probe"
		return desc, nil
	}
	defer s.Close(context.Background(), true)
	state, err := s.getState(ctx)
	if err != nil {
		desc.AuthState = pb.RuntimeAuthState_RUNTIME_AUTH_STATE_PROBE_FAILED
		desc.ProbeError = "Pi get_state failed"
	} else {
		runtimes.SetProbeAuthentication(desc, state.ready())
		if desc.Authenticated {
			desc.AccountLabel = state.Model.Provider
		}
	}
	if level == pb.ProbeLevel_PROBE_LEVEL_MODELS {
		var result struct {
			Models []modelInfo `json:"models"`
		}
		if err := s.call(ctx, request{Type: "get_available_models"}, nil, &result); err == nil {
			for _, model := range result.Models {
				if id := model.qualifiedID(); id != "" {
					desc.Models = append(desc.Models, &pb.ModelDescriptor{
						Id: id, DisplayName: model.Name, ContextWindow: model.ContextWindow,
					})
				}
			}
		}
		if state.Model != nil && state.Model.ID != "unknown" && state.Model.Provider != "unknown" {
			runtimes.SetProbeDefaultModel(desc, state.Model.qualifiedID())
		}
	}
	return desc, nil
}

func (d *Driver) probeVersion(ctx context.Context, path string) string {
	ctx, cancel := context.WithTimeout(ctx, rpcTimeout)
	defer cancel()
	cmd := d.command(ctx, path, "--version")
	cmd.Cancel = func() error {
		procgroup.Terminate(cmd, cleanupGrace)
		return nil
	}
	cmd.WaitDelay = cleanupGrace
	var output bytes.Buffer
	cmd.Stdout = &output
	if err := cmd.Start(); err != nil {
		return ""
	}
	if err := procgroup.Assign(cmd); err != nil {
		procgroup.Terminate(cmd, 0)
		_ = cmd.Wait()
		return ""
	}
	err := cmd.Wait()
	procgroup.Terminate(cmd, cleanupGrace)
	if err != nil {
		return ""
	}
	line, _, _ := strings.Cut(strings.TrimSpace(output.String()), "\n")
	return strings.TrimSpace(line)
}

func (d *Driver) OpenSession(ctx context.Context, req spi.OpenRequest) (spi.RuntimeSession, error) {
	spec := req.Spec
	if spec == nil {
		return nil, errors.New("Pi run spec is required")
	}
	if spec.GetForkSession() {
		return nil, unsupported("Pi RPC does not support fork_session")
	}
	if len(spec.GetMcpServers()) != 0 {
		return nil, unsupported("Pi does not support injecting MCP servers")
	}
	if mode := spec.GetUserQuestionsMode(); mode != "" && mode != "unattended" && spec.GetApprovalMode() != "unattended" && spec.GetApprovalMode() != "auto_safe" {
		return nil, unsupported(fmt.Sprintf("Pi does not support user_questions_mode=%q", mode))
	}
	if mode := spec.GetUserConfigurationMode(); mode != "" && mode != "include" {
		return nil, unsupported(fmt.Sprintf("Pi does not support user_configuration_mode=%q", mode))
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
	if req.SessionStoreDir != "" {
		dir, err := filepath.Abs(filepath.Join(req.SessionStoreDir, "pi"))
		if err != nil {
			return nil, fmt.Errorf("resolve Pi session directory: %w", err)
		}
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return nil, fmt.Errorf("create Pi session directory: %w", err)
		}
		args = append(args, "--session-dir", dir)
	}
	provider, err := configureProvider(req)
	if err != nil {
		return nil, err
	}
	env = append(env, provider.env...)
	if provider.dir != "" {
		args = append(args, "--provider", provider.id)
	}
	if req.Skills != nil {
		for _, skill := range req.Skills.Skills {
			args = append(args, "--skill", skill.Dir)
		}
	}
	for _, option := range []struct{ flag, value string }{
		{"--model", provider.model}, {"--append-system-prompt", spec.GetSystemInstructions()},
		{"--session", spec.GetNativeSessionHandle()}, {"--thinking", spec.GetReasoningEffort()},
	} {
		if option.value != "" {
			args = append(args, option.flag, option.value)
		}
	}

	ctx, cancel := context.WithTimeout(ctx, rpcTimeout)
	defer cancel()
	s, err := d.spawn(ctx, d.executable, req, env, provider.dir, true, args...)
	if err != nil {
		_ = os.RemoveAll(provider.dir)
		return nil, err
	}
	if spec.GetApprovalMode() == "ask" || spec.GetApprovalMode() == "auto_safe" {
		s.emitControl(&pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_WARNING, Message: "Pi does not support host approval"})
	}
	if err := s.open(ctx, input); err != nil {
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

func (d *Driver) spawn(ctx context.Context, path string, req spi.OpenRequest, env []string, configDir string, recording bool, args ...string) (*session, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// The opening request can finish while the run remains active.
	processCtx, cancelProcess := context.WithCancel(context.WithoutCancel(ctx))
	cmd := d.command(processCtx, path, args...)
	cmd.Dir = req.ResolvedWorkdir
	cmd.Env = append(cmd.Environ(), env...)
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
