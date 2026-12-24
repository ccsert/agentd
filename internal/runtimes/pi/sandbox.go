package pi

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"agentd.dev/agentd/internal/runtimes"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/google/uuid"
)

func (d *Driver) spawnSandbox(ctx context.Context, path string, req spi.OpenRequest, env []string, configDir string, policy managedPolicy, recording bool, args ...string) (*session, error) {
	_, homeDir, err := runtimes.EnsureSandboxSessionSubdir(req.Sandbox, "pi-home")
	if err != nil {
		return nil, err
	}
	envMap := runtimes.EnvSliceToSandboxMap(env)
	envMap["HOME"] = homeDir
	if _, tmpDir, err := req.Sandbox.ResolveStaging(spi.SandboxStagingTmp); err == nil {
		envMap["TMPDIR"] = tmpDir
	}
	if policy.Token != "" {
		for k := range envMap {
			switch strings.ToUpper(k) {
			case "NODE_OPTIONS", "NODE_PATH", "LD_PRELOAD", "LD_AUDIT", "DYLD_INSERT_LIBRARIES", "PI_CODING_AGENT_SESSION_DIR":
				delete(envMap, k)
			}
		}
	}
	argv := append(append([]string(nil), d.prefixArgs...), args...)
	proc, err := req.Sandbox.StartProcess(ctx, spi.SandboxProcessSpec{
		Binary: path,
		Args:   argv,
		Dir:    req.Sandbox.Workdir(),
		Env:    envMap,
	})
	if err != nil {
		return nil, fmt.Errorf("start sandboxed Pi RPC: %w", err)
	}
	stderr := runtimes.AttachStderrTail(proc.Stderr())
	s := &session{
		streamID: uuid.NewString(), sessionID: req.Spec.GetSessionId(), runID: req.Spec.GetRunId(),
		diagnostics: runtimes.NewDiagnosticScrubber(req.Spec), stderr: stderr,
		model:     modelInfo{ID: req.Spec.GetModel(), Provider: req.Spec.GetModelProvider().GetProviderId()},
		recording: recording, events: make(chan *pb.RecordEnvelope, eventBuffer+2),
		writes: make(chan request, 1), gate: make(chan struct{}, 1), calls: make(map[string]rpcCall),
		stop: make(chan struct{}), done: make(chan struct{}),
		policy: policy, ready: make(chan struct{}), pending: make(map[string]*pendingInteraction),
		nativeDialogs: make(map[string]string), interactionTTL: time.Duration(req.Spec.GetInteractionTimeoutSeconds()) * time.Second,
		hostManagesDeadlines: req.HostManagesInteractionDeadlines,
	}
	exited, readDone := make(chan struct{}), make(chan struct{})
	s.workers.Go(func() {
		defer close(exited)
		_ = proc.Wait()
	})
	s.workers.Go(func() {
		defer close(readDone)
		defer proc.Stdout().Close()
		s.readLoop(proc.Stdout())
	})
	s.workers.Go(func() { s.writeLoop(proc.Stdin()) })
	s.lifecycle.Go(func() { s.superviseSandbox(proc, exited, readDone, configDir) })
	return s, nil
}

func (s *session) superviseSandbox(proc spi.ManagedProcess, exited, readDone <-chan struct{}, configDir string) {
	defer close(s.done)
	select {
	case <-s.stop:
	case <-readDone:
		s.fail("Pi RPC stdout closed before the session completed")
	case <-exited:
		timer := time.NewTimer(cleanupGrace)
		select {
		case <-s.stop:
		case <-readDone:
		case <-timer.C:
		}
		timer.Stop()
		s.fail("Pi RPC process exited before the session completed")
	}
	grace := cleanupGrace
	if s.force {
		grace = 0
	}
	s.cleanup = proc.Terminate(grace)
	timer := time.NewTimer(cleanupGrace)
	select {
	case <-readDone:
	case <-timer.C:
		_ = proc.Stdout().Close()
	}
	timer.Stop()
	s.workers.Wait()
	if s.cleanup != pb.CleanupState_CLEANUP_STATE_CONFIRMED {
		s.cleanup = proc.Terminate(0)
	}
	if configDir != "" {
		if err := os.RemoveAll(configDir); err != nil && s.cleanup == pb.CleanupState_CLEANUP_STATE_CONFIRMED {
			s.cleanup = pb.CleanupState_CLEANUP_STATE_UNKNOWN
		}
	}
	s.finish()
}
