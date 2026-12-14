// Package kimi adapts Kimi Code's local KAP service.
package kimi

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"time"

	"agentd.dev/agentd/internal/procgroup"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type Driver struct{ executable string }

func New(executable string) *Driver {
	if executable == "" {
		executable = "kimi"
	}
	return &Driver{executable: executable}
}

func (*Driver) ID() string { return "kimi-native" }

func (*Driver) Family() pb.ProtocolFamily { return pb.ProtocolFamily_PROTOCOL_FAMILY_KIMI }

func (*Driver) Source() string { return "builtin" }

const compatibility = "kimi-native requires Kimi Code >=2.7.3 and <3 with KAP 1.0.0 (kimi web --json). Use kimi for ACP."

// The compatibility floor is conservative. Open also verifies the KAP version,
// server identity, model, and permission mode instead of relying on --version.
func compatible(version string) bool {
	var major, minor, patch int
	if _, err := fmt.Sscanf(version, "%d.%d.%d", &major, &minor, &patch); err != nil {
		return false
	}
	return version == fmt.Sprintf("%d.%d.%d", major, minor, patch) && major == 2 && patch >= 0 && (minor > 7 || minor == 7 && patch >= 3)
}

func capabilities() *pb.RuntimeCapabilities {
	c := &pb.RuntimeCapabilities{SupportsUserConfigExclude: true, SupportedApprovalModes: []string{"auto"}, AttributionTier: pb.AttributionTier_ATTRIBUTION_TIER_ATTRIBUTED, RefusedOptions: map[string]string{}}
	for _, opt := range []string{"output_schema_json", "resume", "fork_session", "mcp_servers", "user_questions_mode_host", "user_configuration_include", "skills", "reasoning_effort", "image_input", "model_provider_headers", "system_instructions"} {
		c.RefusedOptions[opt] = "KAP adapter does not support " + opt
	}
	return c
}

func unsupported(msg string) error {
	return &spi.StartupError{Code: pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, Message: msg}
}

func (d *Driver) Probe(ctx context.Context, level pb.ProbeLevel) (*pb.RuntimeDescriptor, error) {
	path, err := exec.LookPath(d.executable)
	desc := &pb.RuntimeDescriptor{RuntimeId: d.ID(), ProtocolFamily: d.Family(), Source: d.Source(), DisplayName: "Kimi Code (KAP)", Installed: err == nil, ExecutablePath: path, Capabilities: capabilities(), AuthState: pb.RuntimeAuthState_RUNTIME_AUTH_STATE_NOT_PROBED, ProbedAt: timestamppb.Now()}
	if err != nil {
		return desc, nil
	}
	if level == pb.ProbeLevel_PROBE_LEVEL_MODELS {
		desc.ModelCatalogState = pb.ModelCatalogState_MODEL_CATALOG_STATE_UNSUPPORTED
	}
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	p, line, err := start(ctx, path, "", "", nil, "--version")
	if err == nil {
		defer p.cleanup()
		v := strings.TrimSpace(string(line))
		if len(v) <= 32 && strings.Trim(v, "0123456789.") == "" {
			desc.Version = v
		}
	}
	if !compatible(desc.Version) {
		desc.Capabilities = &pb.RuntimeCapabilities{RefusedOptions: map[string]string{"native_protocol": compatibility}}
	}
	return desc, nil
}

type process struct {
	cmd    *exec.Cmd
	home   string
	stdout io.ReadCloser
}

func (p *process) cleanup() pb.CleanupState {
	state := procgroup.Terminate(p.cmd, 150*time.Millisecond)
	_ = p.stdout.Close()
	_ = p.cmd.Wait()
	state = procgroup.ConfirmAfterWait(p.cmd, state)
	if err := os.RemoveAll(p.home); err != nil {
		return pb.CleanupState_CLEANUP_STATE_UNKNOWN
	}
	return state
}

func start(ctx context.Context, path, cwd, scratch string, env []string, args ...string) (*process, []byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	home, err := os.MkdirTemp(scratch, "kap-")
	if err != nil {
		return nil, nil, err
	}
	cmd := exec.CommandContext(ctx, path, args...)
	cmd.Cancel = nil
	cmd.Dir = cwd
	if cwd == "" {
		cmd.Dir = home
	}
	cmd.Env = append(env, "PATH="+os.Getenv("PATH"), "HOME="+home, "USERPROFILE="+home, "KIMI_CODE_HOME="+home, "TMPDIR="+home, "SYSTEMROOT="+os.Getenv("SYSTEMROOT"))
	procgroup.Configure(cmd)
	stdout, err := cmd.StdoutPipe()
	if err == nil {
		err = cmd.Start()
	}
	if err != nil {
		_ = os.RemoveAll(home)
		return nil, nil, err
	}
	p := &process{cmd, home, stdout}
	if err := procgroup.Assign(cmd); err != nil {
		p.cleanup()
		return nil, nil, err
	}
	stop := context.AfterFunc(ctx, func() { _ = stdout.Close() })
	line, err := bufio.NewReaderSize(stdout, 16<<10).ReadSlice('\n')
	stop()
	if err != nil || ctx.Err() != nil {
		p.cleanup()
		if ctx.Err() != nil {
			return nil, nil, ctx.Err()
		}
		return nil, nil, unsupported(compatibility)
	}
	return p, line, nil
}

func inputText(text string, parts []*pb.InputPart) (string, error) {
	var b strings.Builder
	b.WriteString(text)
	for _, part := range parts {
		if part.GetKind() != "text" {
			return "", unsupported("kimi-native accepts text only")
		}
		if b.Len() > 0 {
			b.WriteByte('\n')
		}
		b.WriteString(part.GetText())
	}
	return b.String(), nil
}

func config(req spi.OpenRequest) ([]string, error) {
	s := req.Spec
	m := s.GetModelProvider()
	switch {
	case s == nil || req.ResolvedWorkdir == "":
		return nil, errors.New("missing Kimi run spec or workdir")
	case s.GetNativeSessionHandle() != "" || s.GetForkSession() || s.GetForkAnchor() != "":
		return nil, unsupported("kimi-native requires a new session")
	case s.GetOutputSchemaJson() != "" || s.GetStrictOutputSchema():
		return nil, unsupported("kimi-native does not support structured output")
	case s.GetApprovalMode() != "auto":
		return nil, unsupported("kimi-native requires explicit auto approval")
	case s.GetUserQuestionsMode() != "" && s.GetUserQuestionsMode() != "unattended":
		return nil, unsupported("kimi-native requires unattended questions")
	case len(s.GetMcpServers()) != 0:
		return nil, unsupported("kimi-native cannot inject MCP servers")
	case len(s.GetSkills()) != 0 || req.Skills.PromptSection() != "" || s.GetSystemInstructions() != "":
		return nil, unsupported("kimi-native does not support skills or system instructions")
	case s.GetUserConfigurationMode() != "" && s.GetUserConfigurationMode() != "exclude", len(s.GetWorkspace().GetEnvVars()) != 0, len(s.GetRunCredentials()) != 0:
		return nil, unsupported("kimi-native requires isolated configuration")
	case s.GetReasoningEffort() != "":
		return nil, unsupported("kimi-native does not support reasoning effort")
	case len(m.GetHeaders()) != 0 || m.GetWireApi() != pb.ModelWireAPI_MODEL_WIRE_API_OPENAI_CHAT || strings.TrimSpace(m.GetBaseUrl()) == "" || strings.TrimSpace(m.GetApiKey()) == "" || strings.TrimSpace(s.GetModel()) == "":
		return nil, unsupported("kimi-native requires explicit OpenAI Chat model, base URL and API key without extra headers")
	}
	if req.Host != nil {
		req.Host.RegisterSecret(m.GetApiKey())
	}
	return []string{"KIMI_MODEL_NAME=" + s.GetModel(), "KIMI_MODEL_PROVIDER_TYPE=openai", "KIMI_MODEL_API_KEY=" + m.GetApiKey(), "KIMI_MODEL_BASE_URL=" + m.GetBaseUrl()}, nil
}

func (d *Driver) OpenSession(ctx context.Context, req spi.OpenRequest) (spi.RuntimeSession, error) {
	env, err := config(req)
	if err != nil {
		return nil, err
	}
	spec := req.Spec
	text, err := inputText(spec.GetPrompt(), spec.GetInputParts())
	if err != nil {
		return nil, err
	}
	path, err := exec.LookPath(d.executable)
	if err != nil {
		return nil, &spi.StartupError{Code: pb.FailureCode_FAILURE_CODE_RUNTIME_NOT_INSTALLED, Message: "Kimi executable not found"}
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	p, line, err := start(ctx, path, req.ResolvedWorkdir, req.ScratchDir, env, "web", "--json", "--host", "127.0.0.1", "--port", "0")
	if err != nil {
		return nil, err
	}
	api, err := connect(ctx, line, req)
	if err != nil {
		p.cleanup()
		return nil, err
	}
	s := &session{process: p, api: api, run: spec.GetRunId(), sid: spec.GetSessionId(), stream: uuid.NewString(), model: spec.GetModel(), events: make(chan *pb.RecordEnvelope, 128), done: make(chan struct{}), stop: make(chan struct{}), paths: map[string][]string{"main": nil}, items: map[string]string{}}
	if text != "" {
		if err = s.submit(ctx, &input{id: spec.GetInputId(), text: text, sender: spec.GetSender()}); err != nil {
			api.close()
			p.cleanup()
			return nil, err
		}
	}
	s.workers.Add(2)
	go s.drain()
	go s.read()
	return s, nil
}
