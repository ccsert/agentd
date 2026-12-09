package cursor

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"

	"agentd.dev/agentd/internal/procgroup"
	"agentd.dev/agentd/internal/runtimes"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var _ spi.RuntimeDriver = (*Driver)(nil)

// Driver runs the Cursor Agent CLI print protocol.
type Driver struct {
	id, executable string
	prefixArgs     []string // Used by tests to run a fake CLI from the test binary.
}

func New(id string) *Driver {
	return NewWithExecutable(id, "cursor-agent")
}

func NewWithExecutable(id, executable string) *Driver {
	if id == "" {
		id = "cursor"
	}
	if executable == "" {
		executable = "cursor-agent"
	}
	return &Driver{id: id, executable: executable}
}

func (d *Driver) ID() string                { return d.id }
func (d *Driver) Family() pb.ProtocolFamily { return pb.ProtocolFamily_PROTOCOL_FAMILY_CURSOR }
func (d *Driver) Source() string            { return "builtin" }

func capabilities() *pb.RuntimeCapabilities {
	return &pb.RuntimeCapabilities{
		SupportsResume:  true,
		AttributionTier: pb.AttributionTier_ATTRIBUTION_TIER_OPAQUE,
		RefusedOptions: map[string]string{
			"mcp_servers":                "Cursor print mode cannot inject MCP servers",
			"user_questions_mode_host":   "Cursor print mode cannot forward questions to the host",
			"user_configuration_exclude": "Cursor print mode cannot exclude all user configuration",
			"fork_session":               "Cursor print mode cannot fork sessions",
			"image_input":                "Cursor print mode cannot attach image input",
			"reasoning_effort":           "Cursor print mode has no reasoning effort option",
		},
	}
}

func (d *Driver) command(ctx context.Context, path string, args ...string) *exec.Cmd {
	argv := append(append([]string(nil), d.prefixArgs...), args...)
	cmd := exec.CommandContext(ctx, path, argv...)
	procgroup.Configure(cmd)
	return cmd
}

func (d *Driver) Probe(ctx context.Context, _ pb.ProbeLevel) (*pb.RuntimeDescriptor, error) {
	path, err := exec.LookPath(d.executable)
	desc := &pb.RuntimeDescriptor{
		RuntimeId: d.ID(), DisplayName: "Cursor Agent (stream-json)", ProtocolFamily: d.Family(),
		Source: d.Source(), Installed: err == nil, ExecutablePath: path, Capabilities: capabilities(),
		// Print mode provides no account probe.
		AuthState: pb.RuntimeAuthState_RUNTIME_AUTH_STATE_NOT_PROBED, ProbedAt: timestamppb.Now(),
	}
	if err == nil {
		desc.Version = d.probeVersion(ctx, path)
	}
	return desc, nil
}

func (d *Driver) probeVersion(ctx context.Context, path string) string {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	cmd := d.command(ctx, path, "--version")
	var output bytes.Buffer
	cmd.Stdout = &output
	cmd.WaitDelay = cleanupGrace
	if err := startProcess(cmd); err != nil {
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

func startProcess(cmd *exec.Cmd) error {
	if err := cmd.Start(); err != nil {
		return err
	}
	if err := procgroup.Assign(cmd); err != nil {
		procgroup.Terminate(cmd, 0)
		_ = cmd.Wait()
		return fmt.Errorf("isolate Cursor process tree: %w", err)
	}
	return nil
}

func (d *Driver) OpenSession(ctx context.Context, req spi.OpenRequest) (spi.RuntimeSession, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	spec := req.Spec
	if spec == nil {
		return nil, errors.New("Cursor run spec is required")
	}
	if err := validateSpec(spec); err != nil {
		return nil, err
	}
	first, err := newInput(spec.GetInputId(), "", spec.GetSender(), spec.GetPrompt(), spec.GetInputParts())
	if err != nil {
		return nil, err
	}
	path, err := exec.LookPath(d.executable)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", &spi.StartupError{Code: pb.FailureCode_FAILURE_CODE_RUNTIME_NOT_INSTALLED, Message: "Cursor executable was not found"}, err)
	}
	env, err := runEnvironment(req)
	if err != nil {
		return nil, err
	}
	providerEnv, err := providerEnvironment(req)
	if err != nil {
		return nil, err
	}
	instructions := spec.GetSystemInstructions()
	if skills := req.Skills.PromptSection(); skills != "" {
		if instructions != "" {
			instructions += "\n\n"
		}
		instructions += skills
	}
	s := &session{
		driver: d, path: path, workdir: req.ResolvedWorkdir, model: spec.GetModel(), env: append(env, providerEnv...),
		instructions: instructions, providerID: spec.GetModelProvider().GetProviderId(),
		diagnostics: runtimes.NewDiagnosticScrubber(spec),
		streamID:    uuid.NewString(), sessionID: spec.GetSessionId(), runID: spec.GetRunId(),
		handle: spec.GetNativeSessionHandle(), events: make(chan *pb.RecordEnvelope, 256),
		stopping: make(chan struct{}), done: make(chan struct{}),
		cleanup: pb.CleanupState_CLEANUP_STATE_CONFIRMED, outcome: pb.RunState_RUN_STATE_SUCCEEDED,
	}
	if spec.GetApprovalMode() == "ask" || spec.GetApprovalMode() == "auto_safe" {
		s.control(nil, &pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_WARNING, Message: "Cursor does not support host approval"})
	}
	if first.text != "" {
		s.mu.Lock()
		err = s.startTurn(ctx, first)
		s.mu.Unlock()
		if err != nil {
			return nil, err
		}
	}
	return s, nil
}

func validateSpec(spec *pb.RunSpec) error {
	switch {
	case spec.GetForkSession():
		return unsupported("Cursor does not support fork_session")
	case len(spec.GetMcpServers()) != 0:
		return unsupported("Cursor does not support injected mcp_servers")
	case spec.GetApprovalMode() != "auto_safe" && spec.GetApprovalMode() != "unattended" && spec.GetUserQuestionsMode() != "" && spec.GetUserQuestionsMode() != "unattended":
		return unsupported("Cursor does not support user_questions_mode=" + spec.GetUserQuestionsMode())
	case spec.GetUserConfigurationMode() != "" && spec.GetUserConfigurationMode() != "include":
		return unsupported("Cursor does not support user_configuration_mode=" + spec.GetUserConfigurationMode())
	case spec.GetReasoningEffort() != "":
		return unsupported("Cursor does not support reasoning_effort")
	}
	return nil
}

func unsupported(message string) error {
	return &spi.StartupError{Code: pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, Message: message}
}

func runEnvironment(req spi.OpenRequest) ([]string, error) {
	var env []string
	for _, values := range []map[string]string{req.Spec.GetWorkspace().GetEnvVars(), req.Spec.GetRunCredentials()} {
		for key, value := range values {
			if key == "" || strings.ContainsAny(key, "=\x00") || strings.ContainsRune(value, 0) {
				return nil, errors.New("invalid Cursor environment entry")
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
			if value != "" && (strings.HasSuffix(key, "_API_KEY") || strings.HasSuffix(key, "_AUTH_TOKEN") ||
				key == "GITHUB_TOKEN" || key == "GH_TOKEN") {
				req.Host.RegisterSecret(value)
			}
		}
	}
	return env, nil
}
