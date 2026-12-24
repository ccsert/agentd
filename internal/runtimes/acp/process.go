package acp

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"time"

	"agentd.dev/agentd/internal/procgroup"
	"agentd.dev/agentd/internal/runtimes"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	acpsdk "github.com/coder/acp-go-sdk"
	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
)

func startSession(cmd *exec.Cmd, nativeID acpsdk.SessionId, hostQuestions bool, configDir string, spec *agentdv1.RunSpec) (*acpSession, context.Context, error) {
	// Own both parent pipe handles so cmd.Wait can reap the process without
	// closing stdout before the SDK reads the last bytes.
	childInput, input, err := os.Pipe()
	if err != nil {
		return nil, nil, fmt.Errorf("open ACP stdin: %w", err)
	}
	defer childInput.Close()
	output, childOutput, err := os.Pipe()
	if err != nil {
		input.Close()
		return nil, nil, fmt.Errorf("open ACP stdout: %w", err)
	}
	defer childOutput.Close()

	cmd.Stdin, cmd.Stdout = childInput, childOutput
	stderr := runtimes.CaptureStderr(cmd, 250*time.Millisecond)
	procgroup.Configure(cmd)
	if err := cmd.Start(); err != nil {
		input.Close()
		output.Close()
		return nil, nil, fmt.Errorf("start ACP process: %w", err)
	}
	if err := procgroup.Assign(cmd); err != nil {
		input.Close()
		output.Close()
		procgroup.Terminate(cmd, 0)
		_ = cmd.Wait()
		return nil, nil, fmt.Errorf("isolate ACP process tree: %w", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	streamID := uuid.NewString()
	s := &acpSession{
		streamID:      streamID,
		nativeID:      nativeID,
		hostQuestions: hostQuestions,
		approvalMode:  spec.GetApprovalMode(),
		diagnostics:   runtimes.NewDiagnosticScrubber(spec), stderr: stderr,
		modelID: spec.GetModel(), providerID: spec.GetModelProvider().GetProviderId(),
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
	s.conn = sessionConn{acpsdk.NewConnection(s.handleClientRequest, promptWriter{WriteCloser: input, session: s}, diagnosticReader{Reader: output, ready: ready})}
	s.conn.SetLogger(slog.New(diagnostics))
	close(ready)

	exited := make(chan struct{})
	var observeErr error
	s.process.Add(2)
	go func() {
		defer s.process.Done()
		observeErr = procgroup.ObserveExit(cmd)
		close(exited)
	}()
	go s.watchProcess(cmd, input, output, exited, &observeErr, diagnostics, configDir)
	return s, ctx, nil
}

// promptWriter observes a successful SDK write so that cancel/steering cannot
// overtake the prompt. The SDK still owns framing and request serialization.
type promptWriter struct {
	io.WriteCloser
	session *acpSession
}

func (w promptWriter) Write(p []byte) (int, error) {
	// SDK writes are synchronous even when the RPC context has a deadline.
	_ = runtimes.SetWriteDeadline(w.WriteCloser, time.Now().Add(time.Second))
	n, err := w.WriteCloser.Write(p)
	if err != nil {
		// A partial JSON-RPC write leaves the peer stream unusable.
		_ = w.Close()
		return n, err
	}
	var header struct {
		Method string `json:"method"`
	}
	if json.Unmarshal(p, &header) == nil && header.Method == "session/prompt" {
		w.session.mu.Lock()
		if turn := w.session.active; turn != nil {
			close(turn.sent)
		}
		w.session.mu.Unlock()
	}
	return n, nil
}

func (s *acpSession) watchProcess(cmd *exec.Cmd, input, output *os.File, exited <-chan struct{}, observeErr *error, diagnostics *streamDiagnostics, configDir string) {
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
	cleanup := procgroup.TerminateOnExit(cmd, grace, exited)
	input.Close()
	<-exited

	waitErr := cmd.Wait()
	cleanup = procgroup.ConfirmAfterWait(cmd, cleanup)
	if waitErr == nil {
		waitErr = *observeErr
	}

	// Descendants may still hold stdout after the leader exits.
	timer := time.NewTimer(250 * time.Millisecond)
	select {
	case <-s.conn.Done():
	case <-timer.C:
	}
	timer.Stop()
	output.Close()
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
	if err := os.RemoveAll(configDir); err != nil && cleanup == agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED {
		cleanup = agentdv1.CleanupState_CLEANUP_STATE_UNKNOWN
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

	// The kernel stops waiting for new events as soon as Close returns.
	// finish prevents new forwarders from starting, so it is now safe to
	// join the current one without holding the session lock.
	records.wg.Wait()
	if records.truncated {
		cleanup = agentdv1.CleanupState_CLEANUP_STATE_TIMEOUT
	}
	s.cleanup = cleanup
}

func (s *acpSession) stopLocked() {
	s.preview.clear()
	s.closing = true
	s.queue = nil
	close(s.stopping)
	s.cancel()
}

func (s *acpSession) Close(ctx context.Context, force bool) agentdv1.CleanupState {
	s.mu.Lock()
	if !s.closing {
		s.force = force
		s.stopLocked()
	}
	records := s.records
	s.mu.Unlock()
	select {
	case <-s.finished:
		s.process.Wait()
		return s.cleanup
	default:
	}
	// The kernel normally supplies a five-second close budget. Keep a
	// deadline-free caller bounded too if it stopped consuming Events.
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
	}
	select {
	case <-s.finished:
		s.process.Wait()
		return s.cleanup
	case <-ctx.Done():
		records.stopBlockedDrain()
		return agentdv1.CleanupState_CLEANUP_STATE_TIMEOUT
	}
}
