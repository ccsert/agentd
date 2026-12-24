// Package dsh drives the native DeepSeek Harness SDK stdio plugin.
package dsh

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"agentd.dev/agentd/internal/procgroup"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const provider = "deepseek-official"

type Driver struct {
	executable string
}

func New(executable string) *Driver {
	if executable == "" {
		executable = "dsh"
	}
	return &Driver{executable: executable}
}

func (*Driver) ID() string                     { return "dsh-native" }
func (*Driver) Family() pb.ProtocolFamily      { return pb.ProtocolFamily_PROTOCOL_FAMILY_DSH }
func (*Driver) Source() string                 { return "builtin" }
func (*Driver) SupportsSandboxExecution() bool { return true }

func capabilities(persistent bool) *pb.RuntimeCapabilities {
	return &pb.RuntimeCapabilities{
		SupportsResume: persistent, SupportsUserQuestions: true, SupportedApprovalModes: spi.CallbackApprovalModes(),
		AttributionTier: pb.AttributionTier_ATTRIBUTION_TIER_NESTED,
		RefusedOptions:  map[string]string{"mcp_servers": "Use dsh (ACP) for MCP injection", "steer": "DSH SDK only accepts queued prompts", "model_provider": "DSH SDK uses the deepseek-official route"},
	}
}

func (d *Driver) Probe(ctx context.Context, _ pb.ProbeLevel) (*pb.RuntimeDescriptor, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	path, err := exec.LookPath(d.executable)
	return &pb.RuntimeDescriptor{RuntimeId: d.ID(), DisplayName: "DeepSeek Harness (SDK)", Source: d.Source(), ProtocolFamily: d.Family(),
		Installed: err == nil, ExecutablePath: path, Capabilities: capabilities(true), ProbedAt: timestamppb.Now(),
		AuthState: pb.RuntimeAuthState_RUNTIME_AUTH_STATE_NOT_PROBED, ModelCatalogState: pb.ModelCatalogState_MODEL_CATALOG_STATE_UNSUPPORTED}, nil
}

func unsupported(option string) error {
	return &spi.StartupError{Code: pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, Message: "DSH SDK does not support " + option}
}

func validate(req spi.OpenRequest) error {
	spec := req.Spec
	if spec == nil {
		return errors.New("DSH run spec is required")
	}
	switch {
	case spec.GetForkSession() || spec.GetForkAnchor() != "":
		return unsupported("fork")
	case len(spec.GetMcpServers()) > 0:
		return unsupported("MCP injection")
	case spec.GetModelProvider() != nil:
		return unsupported("model provider overrides")
	case len(spec.GetSkills()) > 0 || req.Skills != nil && len(req.Skills.Skills) > 0:
		return unsupported("skills injection")
	case spec.GetSystemInstructions() != "":
		return unsupported("system instructions")
	case spec.GetUserConfigurationMode() != "" && spec.GetUserConfigurationMode() != "include":
		return unsupported("user configuration exclusion")
	case len(spec.GetInputParts()) > 0:
		return unsupported("input parts")
	case spec.GetOutputSchemaJson() != "" || spec.GetStrictOutputSchema():
		return unsupported("output schema")
	}
	switch spec.GetApprovalMode() {
	case "", "ask", "auto", "auto_safe", "unattended":
	default:
		return unsupported("approval mode")
	}
	switch spec.GetUserQuestionsMode() {
	case "", "host", "unattended":
	default:
		return unsupported("user question mode")
	}
	return nil
}

func environment(req spi.OpenRequest, home string) ([]string, error) {
	// The managed profile owns sandbox, credentials directory and executable environment.
	env := []string{"DSH_HOME=" + home, "DSH_PERMISSION_MODE=read-only"}
	for _, key := range []string{"HOME", "USERPROFILE", "PATH", "SystemRoot", "TMPDIR", "TEMP", "TMP", "LANG", "DEEPSEEK_BASE_URL", "DEEPSEEK_API_KEY"} {
		if value, ok := os.LookupEnv(key); ok {
			env = append(env, key+"="+value)
			if key == "DEEPSEEK_API_KEY" && req.Host != nil && value != "" {
				req.Host.RegisterSecret(value)
			}
		}
	}
	for _, values := range []map[string]string{req.Spec.GetWorkspace().GetEnvVars(), req.Spec.GetRunCredentials()} {
		for key, value := range values {
			if key != "DEEPSEEK_API_KEY" || strings.ContainsRune(value, 0) {
				return nil, unsupported("environment override")
			}
			env = append(env, key+"="+value)
			if req.Host != nil && value != "" {
				req.Host.RegisterSecret(value)
			}
		}
	}
	return env, nil
}

func (d *Driver) OpenSession(ctx context.Context, req spi.OpenRequest) (spi.RuntimeSession, error) {
	if err := validate(req); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if req.Sandbox != nil {
		return d.openSandboxSession(ctx, req)
	}
	dir, err := filepath.Abs(req.ResolvedWorkdir)
	if err != nil {
		return nil, err
	}
	persistent := req.SessionStoreDir != ""
	handle := req.Spec.GetNativeSessionHandle()
	if handle != "" {
		id, err := uuid.Parse(handle)
		if !persistent || err != nil || id.String() != handle {
			return nil, &spi.StartupError{Code: pb.FailureCode_FAILURE_CODE_RESUME_UNSAFE, Message: "invalid DSH session handle or missing profile store"}
		}
	} else {
		handle = uuid.NewString()
	}
	home := filepath.Join(req.SessionStoreDir, d.ID(), fmt.Sprintf("%x", sha256.Sum256([]byte(dir))))
	if persistent {
		err = os.MkdirAll(home, 0700)
	} else {
		home, err = os.MkdirTemp(req.ScratchDir, "dsh-")
	}
	if err != nil {
		return nil, err
	}
	started := false
	defer func() {
		if !started && !persistent {
			_ = os.RemoveAll(home)
		}
	}()
	home, err = filepath.Abs(home)
	if err != nil {
		return nil, err
	}
	env, err := environment(req, home)
	if err != nil {
		return nil, err
	}
	// The opening RPC may return before the session ends.
	cmd := exec.CommandContext(context.WithoutCancel(ctx), d.executable, "--profile", "sdk")
	cmd.Dir, cmd.Env = dir, env
	procgroup.Configure(cmd)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		stdin.Close()
		return nil, err
	}
	if err = cmd.Start(); err != nil {
		return nil, err
	}
	if err = procgroup.Assign(cmd); err != nil {
		procgroup.Terminate(cmd, 0)
		_ = cmd.Wait()
		return nil, err
	}
	started = true
	s := newSession(req, handle, persistent)
	s.lifecycle.Go(func() { s.run(cmd, stdin, stdout, home) })
	err = s.call(ctx, command{open: true, text: req.Spec.GetPrompt(), inputID: req.Spec.GetInputId(), sender: req.Spec.GetSender(), cwd: dir})
	if err != nil {
		s.Close(context.Background(), true)
		return nil, err
	}
	return s, nil
}

// Only this actor mutates protocol state. A stalled reader or writer cannot block cancellation.
func (s *session) run(cmd *exec.Cmd, stdin io.WriteCloser, stdout io.ReadCloser, home string) {
	defer close(s.done)
	var workers sync.WaitGroup
	exited := make(chan struct{})
	writerStop := make(chan struct{})
	writeFailed := make(chan struct{})
	frames := make(chan string)
	workers.Go(func() { _ = procgroup.ObserveExit(cmd); close(exited) })
	workers.Go(func() {
		defer close(frames)
		scanner := bufio.NewScanner(stdout)
		scanner.Buffer(nil, 16<<20)
		for scanner.Scan() {
			select {
			case frames <- scanner.Text():
			case <-s.stop:
				return
			}
		}
	})
	workers.Go(func() {
		enc := json.NewEncoder(stdin)
		for {
			select {
			case <-writerStop:
				return
			case msg := <-s.writes:
				if enc.Encode(msg) != nil {
					close(writeFailed)
					return
				}
			}
		}
	})
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
loop:
	for {
		select {
		case <-s.stop:
			break loop
		case <-writeFailed:
			s.fail("DSH SDK stdin failed")
			break loop
		case <-exited:
			s.fail("DSH SDK process exited")
			break loop
		case cmd := <-s.commands:
			s.dispatch(cmd)
		case now := <-ticker.C:
			s.expire(now)
		case line, ok := <-frames:
			if !ok {
				s.fail("DSH SDK stdout closed")
				break loop
			}
			s.receive(line)
		}
	}
	grace := time.Second
	if s.forced.Load() {
		grace = 0
	}
	if grace > 0 {
		// Let the SDK flush its durable session before falling back to process group termination.
		select {
		case s.writes <- request{JSONRPC: "2.0", ID: uuid.NewString(), Method: "shutdown"}:
		default:
		}
		select {
		case <-exited:
		case <-time.After(grace):
		}
	}
	close(writerStop)
	s.cleanup = procgroup.TerminateOnExit(cmd, grace, exited)
	_ = stdin.Close()
	_ = stdout.Close()
	workers.Wait()
	_ = cmd.Wait()
	s.cleanup = procgroup.ConfirmAfterWait(cmd, s.cleanup)
	if !s.persistent && os.RemoveAll(home) != nil {
		s.cleanup = pb.CleanupState_CLEANUP_STATE_UNKNOWN
	}
	s.finish()
}
