package acp

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"time"

	"agentd.dev/agentd/internal/runtimes"
	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	acpsdk "github.com/coder/acp-go-sdk"
	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
)

func (d *Driver) startSandbox(ctx context.Context, req spi.OpenRequest, binPath, cwd string, nativeID acpsdk.SessionId, hostQuestions bool, provider providerConfig) (*acpSession, context.Context, error) {
	_, acpHome, err := runtimes.EnsureSandboxSessionSubdir(req.Sandbox, "acp")
	if err != nil {
		return nil, nil, err
	}
	_, dataDir, err := runtimes.EnsureSandboxSessionSubdir(req.Sandbox, "acp/data")
	if err != nil {
		return nil, nil, err
	}
	_, stateDir, err := runtimes.EnsureSandboxSessionSubdir(req.Sandbox, "acp/state")
	if err != nil {
		return nil, nil, err
	}
	_, cacheDir, err := runtimes.EnsureSandboxSessionSubdir(req.Sandbox, "acp/cache")
	if err != nil {
		return nil, nil, err
	}
	envList, err := spi.MergeRunEnvironment(nil, req.Spec)
	if err != nil {
		return nil, nil, err
	}
	envMap := runtimes.EnvSliceToSandboxMap(envList)
	for k, v := range runtimes.EnvSliceToSandboxMap(provider.env) {
		envMap[k] = v
	}
	envMap["HOME"] = acpHome
	envMap["XDG_DATA_HOME"] = dataDir
	envMap["XDG_STATE_HOME"] = stateDir
	envMap["XDG_CACHE_HOME"] = cacheDir
	envMap["DSH_HOME"] = acpHome + "/dsh"
	envMap["GEMINI_CLI_HOME"] = acpHome
	if _, cfgDir, err := req.Sandbox.ResolveStaging(spi.SandboxStagingConfig); err == nil {
		if _, ok := envMap["XDG_CONFIG_HOME"]; !ok {
			envMap["XDG_CONFIG_HOME"] = cfgDir
		}
	}
	if _, tmpDir, err := req.Sandbox.ResolveStaging(spi.SandboxStagingTmp); err == nil {
		envMap["TMPDIR"] = tmpDir
	}

	proc, err := req.Sandbox.StartProcess(ctx, spi.SandboxProcessSpec{
		Binary: binPath,
		Args:   d.spec.Args,
		Dir:    cwd,
		Env:    envMap,
	})
	if err != nil {
		return nil, nil, fmt.Errorf("start sandboxed ACP process: %w", err)
	}
	stderr := runtimes.AttachStderrTail(proc.Stderr())
	runCtx, cancel := context.WithCancel(context.Background())
	streamID := uuid.NewString()
	s := &acpSession{
		streamID:      streamID,
		nativeID:      nativeID,
		hostQuestions: hostQuestions,
		approvalMode:  req.Spec.GetApprovalMode(),
		diagnostics:   runtimes.NewDiagnosticScrubber(req.Spec), stderr: stderr,
		modelID: req.Spec.GetModel(), providerID: req.Spec.GetModelProvider().GetProviderId(),
		records:      newRecordStream(streamID),
		cancel:       cancel,
		stopping:     make(chan struct{}),
		finished:     make(chan struct{}),
		wake:         make(chan struct{}, 1),
		action:       make(chan struct{}, 1),
		runState:     agentdv1.RunState_RUN_STATE_SUCCEEDED,
		interactions: make(map[string]*pendingInteraction),
		children:     make(map[acpsdk.SessionId]childSession),
		tools:        make(map[toolKey]toolState),
	}
	ready := make(chan struct{})
	diagnostics := &streamDiagnostics{
		Handler: slog.NewTextHandler(io.Discard, nil),
		closed:  make(chan struct{}),
	}
	s.conn = sessionConn{acpsdk.NewConnection(s.handleClientRequest, promptWriter{WriteCloser: proc.Stdin(), session: s}, diagnosticReader{Reader: proc.Stdout(), ready: ready})}
	s.conn.SetLogger(slog.New(diagnostics))
	close(ready)

	exited := make(chan struct{})
	var waitErr error
	s.process.Add(2)
	go func() {
		defer s.process.Done()
		waitErr = proc.Wait()
		close(exited)
	}()
	go s.watchSandboxProcess(proc, exited, &waitErr, diagnostics, provider.dir)
	return s, runCtx, nil
}

func (s *acpSession) watchSandboxProcess(proc spi.ManagedProcess, exited <-chan struct{}, waitErrPtr *error, diagnostics *streamDiagnostics, configDir string) {
	defer s.process.Done()
	defer close(s.finished)

	select {
	case <-s.stopping:
	case <-exited:
	case <-s.conn.Done():
	}

	s.mu.Lock()
	failed, force := !s.closing, s.force
	bridges := s.approvalBridges
	if failed {
		s.stopLocked()
	}
	s.mu.Unlock()

	grace := 3 * time.Second
	if force {
		grace = 0
	}
	cleanup := proc.Terminate(grace)
	<-exited
	waitErr := *waitErrPtr

	timer := time.NewTimer(250 * time.Millisecond)
	select {
	case <-s.conn.Done():
	case <-timer.C:
	}
	timer.Stop()
	_ = proc.Stdout().Close()
	<-s.conn.Done()
	<-diagnostics.closed
	if err := closeApprovalBridges(bridges); err != nil && cleanup == agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED {
		cleanup = agentdv1.CleanupState_CLEANUP_STATE_UNKNOWN
	}
	s.lifecycle.Wait()

	s.mu.Lock()
	drained := s.notificationEnd
	s.mu.Unlock()
	if drained != nil {
		<-drained
	}

	s.mu.Lock()
	if configDir != "" {
		if err := os.RemoveAll(configDir); err != nil && cleanup == agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED {
			cleanup = agentdv1.CleanupState_CLEANUP_STATE_UNKNOWN
		}
	}
	if failed {
		s.runState = agentdv1.RunState_RUN_STATE_FAILED
		message := "ACP process exited unexpectedly"
		if diagnostic := diagnostics.message(); diagnostic != "" {
			message = diagnostic
		} else if waitErr != nil {
			message += ": " + waitErr.Error()
		}
		if !runtimes.UpstreamObserved(s.failure) {
			s.failure = s.diagnostics.Failure(s.stderr.Failure(agentdv1.FailureCode_FAILURE_CODE_PROCESS_CRASHED))
		}
		if s.failure == nil {
			s.failure = &agentdv1.FailureDetail{Code: agentdv1.FailureCode_FAILURE_CODE_PROCESS_CRASHED, Message: message}
		}
	} else if s.active != nil || s.runState == agentdv1.RunState_RUN_STATE_CANCELLED {
		s.runState = agentdv1.RunState_RUN_STATE_CANCELLED
		s.failure = &agentdv1.FailureDetail{Code: agentdv1.FailureCode_FAILURE_CODE_CANCELLED, Message: "ACP session closed during a turn"}
	}
	s.controlLocked(&agentdv1.ControlEvent{
		Kind:         agentdv1.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL,
		RunState:     s.runState,
		CleanupState: cleanup,
		Failure:      s.failure,
		Usage:        proto.CloneOf(s.usage),
	})
	s.controlLocked(&agentdv1.ControlEvent{
		Kind:         agentdv1.ControlEventKind_CONTROL_EVENT_KIND_SESSION_CLOSED,
		CleanupState: cleanup,
	})
	records := s.records
	records.finish()
	s.mu.Unlock()

	records.wg.Wait()
	if records.truncated {
		cleanup = agentdv1.CleanupState_CLEANUP_STATE_TIMEOUT
	}
	s.cleanup = cleanup
}
