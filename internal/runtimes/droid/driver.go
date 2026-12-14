// Package droid drives Factory's stream-jsonrpc stdio protocol.
package droid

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

type Driver struct {
	executable string
	env        []string // test process isolation
	prefix     []string
}

func New(executable string) *Driver {
	if executable == "" {
		executable = "droid"
	}
	return &Driver{executable: executable}
}

func (*Driver) ID() string { return "droid" }

func (*Driver) Source() string { return "builtin" }

func (*Driver) Family() pb.ProtocolFamily { return pb.ProtocolFamily_PROTOCOL_FAMILY_DROID }

func capabilities() *pb.RuntimeCapabilities {
	return &pb.RuntimeCapabilities{SupportsResume: true, SupportedApprovalModes: []string{"ask", "auto", "unattended"}, AttributionTier: pb.AttributionTier_ATTRIBUTION_TIER_OPAQUE,
		RefusedOptions: map[string]string{"mcp_servers": "Droid session MCP injection is unsupported", "model_provider": "configure Droid on the host", "user_configuration_exclude": "Droid uses host configuration"}}
}

func (d *Driver) Probe(ctx context.Context, _ pb.ProbeLevel) (*pb.RuntimeDescriptor, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	path, err := exec.LookPath(d.executable)
	return &pb.RuntimeDescriptor{RuntimeId: d.ID(), DisplayName: "Factory Droid", Source: d.Source(), ProtocolFamily: d.Family(), Capabilities: capabilities(), Installed: err == nil, ExecutablePath: path, ProbedAt: timestamppb.Now(), AuthState: pb.RuntimeAuthState_RUNTIME_AUTH_STATE_NOT_PROBED, ModelCatalogState: pb.ModelCatalogState_MODEL_CATALOG_STATE_NOT_PROBED}, nil
}

func unsupported(msg string) error {
	return &spi.StartupError{Code: pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, Message: "Droid: " + msg}
}

func validate(req spi.OpenRequest) error {
	sp := req.Spec
	switch {
	case sp == nil || req.ResolvedWorkdir == "":
		return errors.New("Droid requires a workspace and run spec")
	case sp.ForkSession || sp.ForkAnchor != "":
		return unsupported("fork")
	case sp.NativeSessionHandle != "" && (len(sp.NativeSessionHandle) != 36 || uuid.Validate(sp.NativeSessionHandle) != nil || sp.SystemInstructions != ""):
		return unsupported("invalid resume ID or system instructions on resume")
	case sp.ModelProvider != nil:
		return unsupported("use host model configuration")
	case sp.UserConfigurationMode != "" && sp.UserConfigurationMode != "include":
		return unsupported("user configuration exclusion")
	case sp.ApprovalMode != "" && sp.ApprovalMode != "ask" && sp.ApprovalMode != "auto" && sp.ApprovalMode != "unattended":
		return unsupported("approval mode")
	case sp.UserQuestionsMode != "" && sp.UserQuestionsMode != "unattended":
		return unsupported("host questions")
	case len(sp.McpServers) > 0 || len(sp.Skills) > 0 || req.Skills.PromptSection() != "":
		return unsupported("MCP and skill injection")
	case sp.OutputSchemaJson != "" || sp.StrictOutputSchema:
		return unsupported("structured output")
	}
	return nil
}

func input(text string, parts []*pb.InputPart) (string, error) {
	var chunks []string
	if text != "" {
		chunks = append(chunks, text)
	}
	for _, p := range parts {
		if p.GetKind() != "text" {
			return "", unsupported("only text is supported")
		}
		chunks = append(chunks, p.Text)
	}
	text = strings.Join(chunks, "\n")
	if len(text) > 1<<20 {
		return "", unsupported("input exceeds 1 MiB")
	}
	return text, nil
}

func (d *Driver) OpenSession(ctx context.Context, req spi.OpenRequest) (spi.RuntimeSession, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if err := validate(req); err != nil {
		return nil, err
	}
	sp := req.Spec
	text, err := input(sp.Prompt, sp.InputParts)
	if err != nil {
		return nil, err
	}
	if _, err := exec.LookPath(d.executable); err != nil {
		return nil, &spi.StartupError{Code: pb.FailureCode_FAILURE_CODE_RUNTIME_NOT_INSTALLED, Message: "Droid executable not found"}
	}
	args := append([]string{}, d.prefix...)
	args = append(args, "exec", "--input-format", "stream-jsonrpc", "--output-format", "stream-jsonrpc")
	cmd := exec.Command(d.executable, args...)
	cmd.Dir = req.ResolvedWorkdir
	cmd.Env = d.env
	env, err := spi.MergeRunEnvironment(cmd.Environ(), sp)
	if err != nil {
		return nil, err
	}
	if env != nil {
		cmd.Env = env
	}
	if req.Host != nil {
		for _, kv := range cmd.Environ() {
			k, v, _ := strings.Cut(kv, "=")
			if v != "" && (strings.HasSuffix(k, "_KEY") || strings.HasSuffix(k, "_TOKEN") || sp.GetWorkspace().GetEnvVars()[k] != "" || sp.RunCredentials[k] != "") {
				req.Host.RegisterSecret(v)
			}
		}
	}
	proc, err := runtimes.StartLineProcess(cmd)
	if err != nil {
		return nil, err
	}
	s := newSession(req)
	s.group.Go(func() { s.run(proc) })
	open, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	select {
	case <-s.done:
		err = s.failureError()
	case <-open.Done():
		err = open.Err()
	case <-s.ready:
		if text != "" {
			err = s.prompt(open, "", sp.InputId, sp.Sender, text)
		}
		if err == nil {
			return s, nil
		}
	}
	s.Close(context.Background(), true)
	return nil, err
}

func (s *session) run(proc *runtimes.LineProcess) {
	defer close(s.done)
	defer close(s.events)
	state, _, _ := proc.Run(16<<20, s.writes, func(lines <-chan string, failed, exited <-chan struct{}) (bool, error) {
		s.loop(lines, failed, exited)
		return s.force, s.fatal
	})
	s.cleanup = state
	s.finish()
}
