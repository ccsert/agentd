// Package qoder implements the session-scoped Qoder CLI daemon v2 transport.
package qoder

import (
	"context"
	"errors"
	"fmt"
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
	executable  string
	prefix, env []string // isolated test process
}

func New(executable string) *Driver {
	if executable == "" {
		executable = "qodercli"
	}
	return &Driver{executable: executable}
}
func (*Driver) ID() string                { return "qoder" }
func (*Driver) Family() pb.ProtocolFamily { return pb.ProtocolFamily_PROTOCOL_FAMILY_QODER }
func (*Driver) Source() string            { return "builtin" }

func capabilities() *pb.RuntimeCapabilities {
	return &pb.RuntimeCapabilities{SupportsResume: true, SupportedApprovalModes: []string{"ask", "auto", "unattended"}, AttributionTier: pb.AttributionTier_ATTRIBUTION_TIER_OPAQUE, RefusedOptions: map[string]string{
		"model_provider": "Only the CLI's configured provider is available",
		"mcp_servers":    "No managed MCP injection",
		"steer":          "Input requires an idle session",
	}}
}
func unsupported(option string) error {
	return &spi.StartupError{Code: pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, Message: "Qoder SDK requires " + option}
}
func (d *Driver) command(flag string) *exec.Cmd {
	cmd := exec.Command(d.executable, append(append([]string{}, d.prefix...), flag)...)
	cmd.Env = d.env
	return cmd
}
func compatible(v string) bool {
	var a, b, c int
	_, err := fmt.Sscanf(v, "%d.%d.%d", &a, &b, &c)
	return err == nil && v == fmt.Sprintf("%d.%d.%d", a, b, c) && a == 1 && c >= 0 && (b > 1 || b == 1 && c >= 81)
}
func (d *Driver) Probe(ctx context.Context, _ pb.ProbeLevel) (*pb.RuntimeDescriptor, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	path, err := exec.LookPath(d.executable)
	desc := &pb.RuntimeDescriptor{RuntimeId: d.ID(), ProtocolFamily: d.Family(), Source: d.Source(), DisplayName: "Qoder CLI (SDK)", Capabilities: capabilities(), Installed: err == nil, ExecutablePath: path, ProbedAt: timestamppb.Now(), AuthState: pb.RuntimeAuthState_RUNTIME_AUTH_STATE_NOT_PROBED, ModelCatalogState: pb.ModelCatalogState_MODEL_CATALOG_STATE_UNSUPPORTED}
	if err != nil {
		return desc, nil
	}
	proc, err := runtimes.StartLineProcess(d.command("--version"))
	if err == nil {
		ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		state, _, _ := proc.Run(4096, nil, func(lines <-chan string, _, _ <-chan struct{}) (bool, error) {
			select {
			case line := <-lines:
				v := strings.TrimSpace(line)
				if len(v) <= 32 && strings.Trim(v, "0123456789.") == "" {
					desc.Version = v
				}
			case <-ctx.Done():
			}
			return false, nil
		})
		if state != pb.CleanupState_CLEANUP_STATE_CONFIRMED {
			desc.Version = ""
		}
	}
	if !compatible(desc.Version) {
		desc.ProbeError = "Requires stable Qoder CLI 1.x >= 1.1.81"
		desc.Capabilities = &pb.RuntimeCapabilities{RefusedOptions: map[string]string{"native_protocol": desc.ProbeError}}
	}
	return desc, nil
}
func validate(req spi.OpenRequest) error {
	s := req.Spec
	if s == nil || req.ResolvedWorkdir == "" {
		return errors.New("missing Qoder run spec or working directory")
	}
	switch {
	case s.ForkSession || s.ForkAnchor != "":
		return unsupported("a non-forked session")
	case s.NativeSessionHandle != "" && !validID(s.NativeSessionHandle):
		return unsupported("a UUID resume handle")
	case s.Model != "" || s.ModelProvider != nil || s.ReasoningEffort != "":
		return unsupported("the default CLI model and effort")
	case len(s.Skills) > 0 || req.Skills.PromptSection() != "" || len(s.McpServers) > 0 || s.SystemInstructions != "":
		return unsupported("no managed tools, skills or instructions")
	case s.OutputSchemaJson != "" || s.StrictOutputSchema:
		return unsupported("unstructured text")
	case len(s.RunCredentials) > 0 || len(s.GetWorkspace().GetEnvVars()) > 0 || s.UserConfigurationMode != "" && s.UserConfigurationMode != "include":
		return unsupported("CLI-managed login and environment")
	case s.ApprovalMode != "" && s.ApprovalMode != "ask" && s.ApprovalMode != "unattended" && s.ApprovalMode != "auto":
		return unsupported("ask, unattended or auto approval")
	case s.UserQuestionsMode != "" && s.UserQuestionsMode != "unattended":
		return unsupported("unattended questions")
	}
	return nil
}
func validID(id string) bool { return len(id) == 36 && uuid.Validate(id) == nil }
func asText(text string, parts []*pb.InputPart) (string, error) {
	for _, part := range parts {
		if part.GetKind() != "text" {
			return "", unsupported("text input")
		}
		if text != "" {
			text += "\n"
		}
		text += part.Text
	}
	if len(text) > 1<<20 || strings.HasPrefix(strings.TrimSpace(text), "/") {
		return "", unsupported("plain text up to 1 MiB without CLI commands")
	}
	return text, nil
}

func (d *Driver) OpenSession(ctx context.Context, req spi.OpenRequest) (spi.RuntimeSession, error) {
	if err := validate(req); err != nil {
		return nil, err
	}
	first, err := asText(req.Spec.Prompt, req.Spec.InputParts)
	if err != nil {
		return nil, err
	}
	desc, err := d.Probe(ctx, pb.ProbeLevel_PROBE_LEVEL_LOCAL)
	if err != nil {
		return nil, err
	}
	if !desc.Installed {
		return nil, &spi.StartupError{Code: pb.FailureCode_FAILURE_CODE_RUNTIME_NOT_INSTALLED, Message: "Qoder CLI not installed"}
	}
	if !compatible(desc.Version) {
		return nil, unsupported("stable CLI 1.x >= 1.1.81")
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	cmd := d.command("--sdk")
	cmd.Dir = req.ResolvedWorkdir
	proc, err := runtimes.StartLineProcess(cmd)
	if err != nil {
		return nil, err
	}
	s := newSession(req)
	s.workers.Go(func() {
		defer close(s.done)
		defer close(s.events)
		state, force, failure := proc.Run(8<<20, s.writes, s.loop)
		s.cleanup = state
		s.finish(force, failure)
	})
	startup, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	select {
	case <-s.ready:
		if first != "" {
			err = s.call(startup, func() error { return s.start("", req.Spec.InputId, req.Spec.Sender, first) })
		}
		if err == nil {
			return s, nil
		}
	case <-s.done:
		err = s.failure
		if err == nil {
			err = errors.New("Qoder exited during startup")
		}
	case <-startup.Done():
		err = startup.Err()
	}
	s.Close(context.Background(), true)
	return nil, err
}
