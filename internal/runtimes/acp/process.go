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
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	acpsdk "github.com/coder/acp-go-sdk"
	"github.com/google/uuid"
)

func startSession(cmd *exec.Cmd, nativeID acpsdk.SessionId, hostQuestions bool) (*acpSession, context.Context, error) {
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
		records:       newRecordStream(streamID),
		cancel:        cancel,
		stopping:      make(chan struct{}),
		finished:      make(chan struct{}),
		wake:          make(chan struct{}, 1),
		action:        make(chan struct{}, 1),
		runState:      agentdv1.RunState_RUN_STATE_SUCCEEDED,
		interactions:  make(map[string]*pendingInteraction),
		children:      make(map[acpsdk.SessionId]childSession),
		tools:         make(map[toolKey]toolState),
	}
	s.conn = acpsdk.NewClientSideConnection(s, promptWriter{File: input, session: s}, output)
	// SDK diagnostics can include raw protocol payloads. The event stream goes
	// through the host's redactor before persistence and publication.
	s.conn.SetLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))

	exited := make(chan error, 1)
	s.process.Add(2)
	go func() {
		defer s.process.Done()
		exited <- cmd.Wait()
	}()
	go s.watchProcess(cmd, input, output, exited)
	return s, ctx, nil
}

// promptWriter observes a successful SDK write so that cancel/steering cannot
// overtake the prompt. The SDK still owns framing and request serialization.
type promptWriter struct {
	*os.File
	session *acpSession
}

func (w promptWriter) Write(p []byte) (int, error) {
	// SDK writes are synchronous even when the RPC context has a deadline.
	_ = w.SetWriteDeadline(time.Now().Add(time.Second))
	n, err := w.File.Write(p)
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

func (s *acpSession) watchProcess(cmd *exec.Cmd, input, output *os.File, exited <-chan error) {
	defer s.process.Done()
	defer close(s.finished)

	var waitErr error
	var reaped bool
	select {
	case <-s.stopping:
	case waitErr = <-exited:
		reaped = true
	case <-s.conn.Done():
	}

	s.mu.Lock()
	failed, force := !s.closing, s.force
	if failed {
		s.stopLocked()
	}
	s.mu.Unlock()

	grace := 3 * time.Second
	if force {
		grace = 0
	}
	cleanup := procgroup.Terminate(cmd, grace)
	input.Close()
	if !reaped {
		waitErr = <-exited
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
	s.lifecycle.Wait()

	s.mu.Lock()
	drained := s.notificationEnd
	s.mu.Unlock()
	if drained != nil {
		<-drained
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.cleanup = cleanup
	if failed {
		s.runState = agentdv1.RunState_RUN_STATE_FAILED
		message := "ACP process exited unexpectedly"
		if waitErr != nil {
			message += ": " + waitErr.Error()
		}
		s.failure = &agentdv1.FailureDetail{Code: agentdv1.FailureCode_FAILURE_CODE_PROCESS_CRASHED, Message: message}
	} else if s.active != nil || s.runState == agentdv1.RunState_RUN_STATE_CANCELLED {
		s.runState = agentdv1.RunState_RUN_STATE_CANCELLED
		s.failure = &agentdv1.FailureDetail{Code: agentdv1.FailureCode_FAILURE_CODE_CANCELLED, Message: "ACP session closed during a turn"}
	}
	s.controlLocked(&agentdv1.ControlEvent{
		Kind:         agentdv1.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL,
		RunState:     s.runState,
		CleanupState: cleanup,
		Failure:      s.failure,
	})
	s.controlLocked(&agentdv1.ControlEvent{
		Kind:         agentdv1.ControlEventKind_CONTROL_EVENT_KIND_SESSION_CLOSED,
		CleanupState: cleanup,
	})
	s.records.finish()
}

func (s *acpSession) stopLocked() {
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
	s.mu.Unlock()
	select {
	case <-s.finished:
		s.process.Wait()
		return s.cleanup
	default:
	}
	select {
	case <-s.finished:
		s.process.Wait()
		return s.cleanup
	case <-ctx.Done():
		return agentdv1.CleanupState_CLEANUP_STATE_TIMEOUT
	}
}
