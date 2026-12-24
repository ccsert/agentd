package codex

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"time"

	"agentd.dev/agentd/internal/procgroup"
	"agentd.dev/agentd/internal/runtimes"
	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

const cleanupGrace = 300 * time.Millisecond

type stopReason struct {
	failure *agentdv1.FailureDetail
	force   bool
}

func (d *Driver) spawn(ctx context.Context, path string, req spi.OpenRequest, env []string, configDir string, configArgs ...string) (*session, error) {
	args := append(d.args("app-server", "--listen", "stdio://"), configArgs...)
	if req.Sandbox != nil {
		return d.spawnSandbox(ctx, path, req, env, configDir, args)
	}
	cmd := exec.CommandContext(ctx, path, args...)
	// The supervisor owns process-group termination after an RPC times out.
	cmd.Cancel = nil
	cmd.Dir = req.ResolvedWorkdir
	if len(env) != 0 {
		cmd.Env = append(cmd.Environ(), env...)
	}
	procgroup.Configure(cmd)

	// Own the pipes so Wait can reap the leader concurrently without closing
	// stdout while the reader is draining its final frames.
	childIn, stdin, err := os.Pipe()
	if err != nil {
		return nil, fmt.Errorf("open codex stdin: %w", err)
	}
	defer childIn.Close()
	stdout, childOut, err := os.Pipe()
	if err != nil {
		stdin.Close()
		return nil, fmt.Errorf("open codex stdout: %w", err)
	}
	defer childOut.Close()

	cmd.Stdin, cmd.Stdout = childIn, childOut
	stderr := runtimes.CaptureStderr(cmd, cleanupGrace)
	if err := cmd.Start(); err != nil {
		stdin.Close()
		stdout.Close()
		procgroup.Terminate(cmd, 0)
		return nil, fmt.Errorf("start codex app-server: %w", err)
	}
	if err := procgroup.Assign(cmd); err != nil {
		stdin.Close()
		stdout.Close()
		procgroup.Terminate(cmd, 0)
		_ = cmd.Wait()
		return nil, fmt.Errorf("isolate Codex process tree: %w", err)
	}
	s := newSession(req)
	s.workers.Go(func() {
		s.waitErr = cmd.Wait()
		close(s.exited)
	})
	s.workers.Go(func() { s.writeLoop(stdin) })
	s.workers.Go(func() { s.readLoop(stdout) })
	s.workers.Go(s.dispatchQueue)
	s.lifecycle.Go(func() { s.supervise(cmd, stdin, stdout, configDir, stderr) })
	return s, nil
}

func (d *Driver) spawnSandbox(ctx context.Context, path string, req spi.OpenRequest, env []string, configDir string, args []string) (*session, error) {
	proc, err := req.Sandbox.StartProcess(ctx, spi.SandboxProcessSpec{
		Binary: path,
		Args:   args,
		Dir:    req.Sandbox.Workdir(),
		Env:    runtimes.EnvSliceToSandboxMap(env),
	})
	if err != nil {
		return nil, fmt.Errorf("start sandboxed codex app-server: %w", err)
	}
	stderr := runtimes.AttachStderrTail(proc.Stderr())
	s := newSession(req)
	s.workers.Go(func() {
		s.waitErr = proc.Wait()
		close(s.exited)
	})
	s.workers.Go(func() { s.writeLoop(proc.Stdin()) })
	s.workers.Go(func() { s.readLoop(proc.Stdout()) })
	s.workers.Go(s.dispatchQueue)
	s.lifecycle.Go(func() { s.superviseSandbox(proc, configDir, stderr) })
	return s, nil
}

func (s *session) superviseSandbox(proc spi.ManagedProcess, configDir string, stderr *runtimes.StderrTail) {
	defer close(s.finished)
	select {
	case <-s.stop:
	case <-s.exited:
		timer := time.NewTimer(cleanupGrace)
		select {
		case <-s.readDone:
		case <-s.stop:
		case <-timer.C:
		}
		timer.Stop()
		s.processFailure("codex app-server exited unexpectedly")
	}

	grace := cleanupGrace
	if s.reason.force {
		grace = 0
	}
	s.cleanup = proc.Terminate(grace)
	timer := time.NewTimer(cleanupGrace)
	select {
	case <-s.readDone:
	case <-timer.C:
	}
	timer.Stop()
	_ = proc.Stdout().Close()
	s.workers.Wait()
	if configDir != "" {
		if err := os.RemoveAll(configDir); err != nil && s.cleanup == agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED {
			s.cleanup = agentdv1.CleanupState_CLEANUP_STATE_UNKNOWN
		}
	}
	failure := s.reason.failure
	if failure.GetCode() == agentdv1.FailureCode_FAILURE_CODE_PROCESS_CRASHED && !runtimes.UpstreamObserved(failure) {
		if upstream := stderr.Failure(failure.Code); upstream != nil {
			s.mu.Lock()
			failure = s.diagnostics.Failure(upstream)
			s.mu.Unlock()
		} else if failure.Evidence == "" && s.waitErr != nil {
			failure.Evidence = s.waitErr.Error()
		}
	}
	s.finish(failure)
}

var _ io.WriteCloser = (*os.File)(nil)

func (s *session) requestStop(reason stopReason) {
	s.stopOnce.Do(func() {
		s.reason = reason
		close(s.stop)
	})
}

func (s *session) processFailure(message string) {
	s.requestStop(stopReason{failure: &agentdv1.FailureDetail{
		Code: agentdv1.FailureCode_FAILURE_CODE_PROCESS_CRASHED, Message: message,
	}})
}

func (s *session) supervise(cmd *exec.Cmd, stdin, stdout *os.File, configDir string, stderr *runtimes.StderrTail) {
	defer close(s.finished)
	select {
	case <-s.stop:
	case <-s.exited:
		// Descendants can inherit stdout. A dead leader must still finish
		// even if a descendant keeps that pipe open.
		timer := time.NewTimer(cleanupGrace)
		select {
		case <-s.readDone:
		case <-s.stop:
		case <-timer.C:
		}
		timer.Stop()
		s.processFailure("codex app-server exited unexpectedly")
	}

	// Closing stdin first gives codex app-server an immediate EOF to exit cleanly.
	stdin.Close()
	grace := cleanupGrace
	if s.reason.force {
		grace = 0
	}
	s.cleanup = procgroup.Terminate(cmd, grace)
	if s.cleanup != agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED {
		// A naturally exiting leader may vanish from Getpgid just before
		// Wait reports its exit. Recheck the group after that transition.
		timer := time.NewTimer(cleanupGrace)
		select {
		case <-s.exited:
		case <-timer.C:
		}
		timer.Stop()
		s.cleanup = confirmGroupCleanup(cmd, s.cleanup, grace)
	}
	timer := time.NewTimer(cleanupGrace)
	select {
	case <-s.readDone:
	case <-timer.C:
	}
	timer.Stop()
	stdout.Close()
	s.workers.Wait()
	if err := os.RemoveAll(configDir); err != nil && s.cleanup == agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED {
		s.cleanup = agentdv1.CleanupState_CLEANUP_STATE_UNKNOWN
	}

	failure := s.reason.failure
	if failure.GetCode() == agentdv1.FailureCode_FAILURE_CODE_PROCESS_CRASHED && !runtimes.UpstreamObserved(failure) {
		if upstream := stderr.Failure(failure.Code); upstream != nil {
			s.mu.Lock()
			failure = s.diagnostics.Failure(upstream)
			s.mu.Unlock()
		} else if failure.Evidence == "" && s.waitErr != nil {
			failure.Evidence = s.waitErr.Error()
		}
	}
	s.finish(failure)
}

func (s *session) Close(ctx context.Context, force bool) agentdv1.CleanupState {
	s.requestStop(stopReason{force: force})
	select {
	case <-s.finished:
		s.lifecycle.Wait()
		return s.cleanup
	default:
	}
	select {
	case <-s.finished:
		s.lifecycle.Wait()
		return s.cleanup
	case <-ctx.Done():
		return agentdv1.CleanupState_CLEANUP_STATE_TIMEOUT
	}
}
