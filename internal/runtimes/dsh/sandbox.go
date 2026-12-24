package dsh

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"path"
	"strings"
	"sync"
	"time"

	"agentd.dev/agentd/internal/runtimes"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/google/uuid"
)

func (d *Driver) openSandboxSession(ctx context.Context, req spi.OpenRequest) (spi.RuntimeSession, error) {
	cwd := req.Sandbox.Workdir()
	handle := req.Spec.GetNativeSessionHandle()
	if handle != "" {
		id, err := uuid.Parse(handle)
		if err != nil || id.String() != handle {
			return nil, &spi.StartupError{Code: pb.FailureCode_FAILURE_CODE_RESUME_UNSAFE, Message: "invalid DSH session handle"}
		}
	} else {
		handle = uuid.NewString()
	}

	sub := path.Join(d.ID(), fmt.Sprintf("%x", sha256.Sum256([]byte(cwd))))
	_, sandboxDSHHome, err := runtimes.EnsureSandboxSessionSubdir(req.Sandbox, sub)
	if err != nil {
		return nil, err
	}
	_, sandboxUserHome, err := runtimes.EnsureSandboxSessionSubdir(req.Sandbox, "dsh-home")
	if err != nil {
		return nil, err
	}
	env := map[string]string{
		"DSH_HOME":            sandboxDSHHome,
		"DSH_PERMISSION_MODE": "read-only",
		"HOME":                sandboxUserHome,
	}
	if _, tmpDir, err := req.Sandbox.ResolveStaging(spi.SandboxStagingTmp); err == nil {
		env["TMPDIR"] = tmpDir
	}
	for _, values := range []map[string]string{req.Spec.GetWorkspace().GetEnvVars(), req.Spec.GetRunCredentials()} {
		for key, value := range values {
			if (key != "DEEPSEEK_API_KEY" && key != "DEEPSEEK_BASE_URL") || strings.ContainsRune(value, 0) {
				return nil, unsupported("environment override")
			}
			env[key] = value
			if req.Host != nil && value != "" && key == "DEEPSEEK_API_KEY" {
				req.Host.RegisterSecret(value)
			}
		}
	}

	proc, err := req.Sandbox.StartProcess(ctx, spi.SandboxProcessSpec{
		Binary: d.executable,
		Args:   []string{"--profile", "sdk"},
		Dir:    cwd,
		Env:    env,
	})
	if err != nil {
		return nil, fmt.Errorf("start sandboxed DSH SDK: %w", err)
	}
	s := newSession(req, handle, true)
	s.sandbox = true
	s.lifecycle.Go(func() { s.runSandbox(proc) })
	if err := s.call(ctx, command{open: true, text: req.Spec.GetPrompt(), inputID: req.Spec.GetInputId(), sender: req.Spec.GetSender(), cwd: cwd}); err != nil {
		s.Close(context.Background(), true)
		return nil, err
	}
	return s, nil
}

func (s *session) runSandbox(proc spi.ManagedProcess) {
	defer close(s.done)
	var workers sync.WaitGroup
	exited := make(chan struct{})
	writerStop := make(chan struct{})
	writeFailed := make(chan struct{})
	frames := make(chan string)
	_ = runtimes.AttachStderrTail(proc.Stderr())
	workers.Go(func() { _ = proc.Wait(); close(exited) })
	workers.Go(func() {
		defer close(frames)
		scanner := bufio.NewScanner(proc.Stdout())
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
		enc := json.NewEncoder(proc.Stdin())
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
	s.cleanup = proc.Terminate(grace)
	_ = proc.Stdin().Close()
	_ = proc.Stdout().Close()
	workers.Wait()
	s.finish()
}
