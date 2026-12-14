// Package bottega drives a dedicated Bottega protocol 1 process.
package bottega

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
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
		executable = "bottega"
	}
	return &Driver{executable}
}
func (*Driver) ID() string                { return "bottega" }
func (*Driver) Family() pb.ProtocolFamily { return pb.ProtocolFamily_PROTOCOL_FAMILY_BOTTEGA }
func (*Driver) Source() string            { return "builtin" }

func capabilities(persist bool) *pb.RuntimeCapabilities {
	return &pb.RuntimeCapabilities{
		SupportsResume: persist, SupportsSteer: true, SupportsUserConfigExclude: true, SupportedApprovalModes: []string{"auto"},
		AttributionTier: pb.AttributionTier_ATTRIBUTION_TIER_OPAQUE,
		RefusedOptions:  map[string]string{"mcp_servers": "Bottega chat only", "model_provider_headers": "custom headers unavailable", "fork_session": "no native fork"},
	}
}

func (d *Driver) Probe(ctx context.Context, _ pb.ProbeLevel) (*pb.RuntimeDescriptor, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	path, err := exec.LookPath(d.executable)
	return &pb.RuntimeDescriptor{
		RuntimeId: d.ID(), DisplayName: "Bottega", Source: d.Source(), ProtocolFamily: d.Family(),
		Installed: err == nil, ExecutablePath: path, Capabilities: capabilities(true),
		AuthState:         pb.RuntimeAuthState_RUNTIME_AUTH_STATE_NOT_PROBED,
		ModelCatalogState: pb.ModelCatalogState_MODEL_CATALOG_STATE_UNSUPPORTED,
		ProbedAt:          timestamppb.Now(),
	}, nil
}

func unsupported(reason string) error {
	return &spi.StartupError{Code: pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, Message: "Bottega: " + reason}
}

var handlePattern = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,128}$`)

func validate(req spi.OpenRequest) error {
	sp := req.Spec
	if sp == nil || req.ResolvedWorkdir == "" {
		return errors.New("Bottega requires spec and workdir")
	}
	p := sp.ModelProvider
	switch {
	case sp.ApprovalMode != "auto" || sp.UserQuestionsMode != "" && sp.UserQuestionsMode != "unattended":
		return unsupported("requires explicit auto and unattended questions")
	case sp.NativeSessionHandle != "" && (req.SessionStoreDir == "" || !handlePattern.MatchString(sp.NativeSessionHandle)):
		return unsupported("invalid session handle or missing store")
	case len(sp.Prompt) > 1<<20:
		return unsupported("prompt exceeds 1 MiB")
	case sp.ForkSession || sp.ForkAnchor != "" || sp.OutputSchemaJson != "" || sp.StrictOutputSchema:
		return unsupported("fork or schema")
	case len(sp.McpServers) > 0 || len(sp.Skills) > 0 || req.Skills.PromptSection() != "" || len(sp.InputParts) > 0:
		return unsupported("text only without skills or MCP")
	case sp.UserConfigurationMode != "" && sp.UserConfigurationMode != "exclude" || len(sp.RunCredentials) > 0 || len(sp.GetWorkspace().GetEnvVars()) > 0:
		return unsupported("requires isolated configuration")
	case p.GetWireApi() != pb.ModelWireAPI_MODEL_WIRE_API_ANTHROPIC_MESSAGES || len(p.GetHeaders()) > 0 || strings.TrimSpace(p.GetApiKey()) == "" || strings.TrimSpace(sp.Model) == "":
		return unsupported("requires Anthropic Messages model and key without custom headers")
	}
	u, err := url.Parse(p.BaseUrl)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Scheme != "https" && u.Scheme != "http") {
		return unsupported("invalid provider URL")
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
	cwd, err := filepath.Abs(req.ResolvedWorkdir)
	if err != nil {
		return nil, err
	}
	sp := req.Spec
	p := sp.ModelProvider
	if req.Host != nil {
		req.Host.RegisterSecret(p.ApiKey)
	}
	persist := req.SessionStoreDir != ""
	key := sha256.Sum256([]byte(cwd + "\x00" + p.BaseUrl + "\x00" + sp.Model))
	home := filepath.Join(req.SessionStoreDir, d.ID(), fmt.Sprintf("%x", key))
	if persist {
		err = os.MkdirAll(home, 0700)
	} else {
		home, err = os.MkdirTemp(req.ScratchDir, "bottega-")
	}
	if err != nil {
		return nil, err
	}
	started := false
	defer func() {
		if !started && !persist {
			_ = os.RemoveAll(home)
		}
	}()
	path, err := exec.LookPath(d.executable)
	if err != nil {
		return nil, &spi.StartupError{Code: pb.FailureCode_FAILURE_CODE_RUNTIME_NOT_INSTALLED, Message: "Bottega executable unavailable"}
	}
	cmd := exec.Command(path, "serve")
	cmd.Dir = cwd
	cmd.Env = []string{
		"HOME=" + home, "USERPROFILE=" + home, "TMPDIR=" + home,
		"BOTTEGA_HOME=" + filepath.Join(home, ".bottega"),
		"CODEX_HOME=" + filepath.Join(home, ".codex"),
		"SYSTEMROOT=" + os.Getenv("SYSTEMROOT"), "PATH=" + os.Getenv("PATH"),
		"ANTHROPIC_API_KEY=" + p.ApiKey,
	}
	procgroup.Configure(cmd)
	in, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		_ = in.Close()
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
	s := &session{
		stream: uuid.NewString(), runID: sp.RunId, sessionID: sp.SessionId, persist: persist,
		events: make(chan *pb.RecordEnvelope, 258), done: make(chan struct{}), stop: make(chan struct{}),
		calls: make(chan call), writes: make(chan any, 4), frames: make(chan string, 4),
		broken: make(chan struct{}), state: pb.RunState_RUN_STATE_SUCCEEDED,
	}
	s.lifecycle.Go(func() { s.serve(cmd, in, out, home) })
	err = s.invoke(ctx, func() error {
		if err := s.open(cwd, sp); err != nil {
			return err
		}
		if sp.Prompt != "" {
			return s.input("prompt", sp.Prompt, sp.InputId, sp.Sender)
		}
		return nil
	})
	if err != nil {
		s.Close(context.Background(), true)
		return nil, err
	}
	return s, nil
}

func (s *session) serve(cmd *exec.Cmd, in io.WriteCloser, out io.ReadCloser, home string) {
	var workers sync.WaitGroup
	exited := make(chan struct{})
	workers.Go(func() {
		scan := bufio.NewScanner(out)
		scan.Buffer(nil, 2<<20)
		defer close(s.frames)
		for scan.Scan() {
			select {
			case s.frames <- scan.Text():
			case <-s.stop:
				return
			}
		}
	})
	workers.Go(func() {
		encoder := json.NewEncoder(in)
		for msg := range s.writes {
			if encoder.Encode(msg) != nil {
				close(s.broken)
				return
			}
		}
	})
	workers.Go(func() { _ = procgroup.ObserveExit(cmd); close(exited) })
	err := s.loop()
	if err != nil && !errors.Is(err, errClosing) {
		s.state = pb.RunState_RUN_STATE_FAILED
		s.failure = &pb.FailureDetail{Code: pb.FailureCode_FAILURE_CODE_PROCESS_CRASHED, Message: "Bottega protocol connection failed"}
	} else if s.turn != "" {
		s.state = pb.RunState_RUN_STATE_CANCELLED
		s.failure = &pb.FailureDetail{Code: pb.FailureCode_FAILURE_CODE_CANCELLED, Message: "Bottega turn cancelled"}
	}
	s.shutdown(false)
	if !s.force.Load() {
		select {
		case s.writes <- map[string]string{"id": "end", "method": "dispose"}:
		default:
		}
		select {
		case <-exited:
		case <-time.After(time.Second):
		}
	}
	close(s.writes)
	s.cleanup = procgroup.TerminateOnExit(cmd, 150*time.Millisecond, exited)
	_ = in.Close()
	_ = out.Close()
	workers.Wait()
	_ = cmd.Wait()
	s.cleanup = procgroup.ConfirmAfterWait(cmd, s.cleanup)
	if !s.persist && os.RemoveAll(home) != nil {
		s.cleanup = pb.CleanupState_CLEANUP_STATE_UNKNOWN
	}
	s.terminal()
	close(s.done)
}
