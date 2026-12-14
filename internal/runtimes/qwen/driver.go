// Package qwen implements Qwen Code's bidirectional SDK stream-json protocol.
package qwen

import (
	"context"
	"errors"
	"os/exec"
	"strings"
	"time"

	"agentd.dev/agentd/internal/runtimes"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const maxFrame = 8 << 20

type Driver struct {
	executable  string
	prefix      []string // Go protocol fixture
	environment []string // isolated CLI test environment
}

func New(executable string) *Driver {
	if strings.TrimSpace(executable) == "" {
		executable = "qwen"
	}
	return &Driver{executable: executable}
}
func (*Driver) ID() string                { return "qwen-native" }
func (*Driver) Family() pb.ProtocolFamily { return pb.ProtocolFamily_PROTOCOL_FAMILY_QWEN }
func (*Driver) Source() string            { return "builtin" }
func capabilities() *pb.RuntimeCapabilities {
	return &pb.RuntimeCapabilities{SupportsMcpStdio: true, SupportsMcpHttp: true, SupportsResume: true, SupportsWithdraw: true,
		SupportedApprovalModes: []string{"auto", "ask", "unattended"},
		AttributionTier:        pb.AttributionTier_ATTRIBUTION_TIER_OPAQUE,
		RefusedOptions:         map[string]string{"mcp_allowed_tools": "Qwen SDK cannot enforce managed tool lists", "steer": "Qwen SDK requires a completed turn", "model_provider": "Use the local Qwen CLI provider"}}
}
func (d *Driver) Probe(ctx context.Context, _ pb.ProbeLevel) (*pb.RuntimeDescriptor, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	path, err := exec.LookPath(d.executable)
	return &pb.RuntimeDescriptor{RuntimeId: d.ID(), DisplayName: "Qwen Code (native SDK)", ProtocolFamily: d.Family(), Installed: err == nil, ExecutablePath: path, Source: d.Source(), Capabilities: capabilities(), AuthState: pb.RuntimeAuthState_RUNTIME_AUTH_STATE_NOT_PROBED, ModelCatalogState: pb.ModelCatalogState_MODEL_CATALOG_STATE_NOT_PROBED, ProbedAt: timestamppb.Now()}, nil
}
func unsupported(key string) error {
	return &spi.StartupError{Code: pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, Message: "Qwen SDK does not support " + key}
}
func validate(req spi.OpenRequest) error {
	sp := req.Spec
	switch {
	case sp == nil:
		return errors.New("Qwen requires a run spec")
	case sp.ForkSession || sp.ForkAnchor != "":
		return unsupported("fork_session")
	case sp.UserConfigurationMode != "" && sp.UserConfigurationMode != "include":
		return unsupported("user_configuration_mode")
	case sp.ModelProvider != nil:
		return unsupported("model_provider")
	case sp.ReasoningEffort != "":
		return unsupported("reasoning_effort")
	case sp.OutputSchemaJson != "" || sp.StrictOutputSchema:
		return unsupported("output_schema_json")

	case sp.SystemInstructions != "" || len(sp.Skills) > 0 || req.Skills.PromptSection() != "":
		return unsupported("system_instructions or skills")
	case sp.NativeSessionHandle != "" && (len(sp.NativeSessionHandle) != 36 || uuid.Validate(sp.NativeSessionHandle) != nil):
		return unsupported("non-UUID native_session_handle")
	}
	switch sp.ApprovalMode {
	case "", "auto", "ask", "unattended":
	default:
		return unsupported("approval_mode")
	}
	switch sp.UserQuestionsMode {
	case "", "host", "unattended":
	default:
		return unsupported("user_questions_mode")
	}
	return nil
}

func (d *Driver) OpenSession(ctx context.Context, req spi.OpenRequest) (spi.RuntimeSession, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := validate(req); err != nil {
		return nil, err
	}
	sp := req.Spec
	servers, err := mcpServers(req)
	if err != nil {
		return nil, err
	}
	first, err := newInput("", sp.InputId, sp.Sender, sp.Prompt, sp.InputParts)
	if err != nil {
		return nil, err
	}
	handle, flag := sp.NativeSessionHandle, "--resume"
	if handle == "" {
		handle, flag = uuid.NewString(), "--session-id"
	}
	args := append([]string(nil), d.prefix...)
	args = append(args, "--input-format", "stream-json", "--output-format", "stream-json", "--channel=SDK", "--approval-mode", "default", flag, handle)
	if sp.Model != "" {
		args = append(args, "--model="+sp.Model)
	}
	cmd := exec.Command(d.executable, args...)

	cmd.Dir = req.ResolvedWorkdir
	cmd.Env = d.environment
	env, err := spi.MergeRunEnvironment(cmd.Environ(), sp)
	if err != nil {
		return nil, err
	}
	if env != nil {
		cmd.Env = env
	}
	if req.Host != nil {
		for _, entry := range cmd.Environ() {
			key, value, _ := strings.Cut(entry, "=")
			if value != "" && (strings.HasSuffix(key, "_KEY") || strings.HasSuffix(key, "_TOKEN") || sp.GetWorkspace().GetEnvVars()[key] != "") {
				req.Host.RegisterSecret(value)
			}
		}
	}
	proc, err := runtimes.StartLineProcess(cmd)
	if err != nil {
		return nil, err
	}
	s := newSession(req, handle)
	s.servers = servers
	s.lifecycle.Go(func() { s.run(proc) })
	wait, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	select {
	case <-s.ready:
		if first.text == "" {
			return s, nil
		}
		err = s.call(wait, func() error { return s.start(first) })
		if err == nil {
			return s, nil
		}
	case <-s.done:
		err = errors.New("Qwen SDK initialization failed")
	case <-wait.Done():
		err = wait.Err()
	}
	s.Close(context.Background(), true)
	return nil, err
}

func (s *session) run(proc *runtimes.LineProcess) {
	defer close(s.done)
	defer close(s.events)
	state, force, err := proc.Run(maxFrame, s.writes, s.loop)
	s.cleanup = state
	s.finish(force, err)
}
