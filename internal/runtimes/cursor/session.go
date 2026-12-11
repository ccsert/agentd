package cursor

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"time"

	"agentd.dev/agentd/internal/procgroup"
	"agentd.dev/agentd/internal/runtimes"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const cleanupGrace = 300 * time.Millisecond

var _ spi.RuntimeSession = (*session)(nil)

type session struct {
	driver                           *Driver
	path, workdir, model, providerID string
	diagnostics                      runtimes.DiagnosticScrubber
	env                              []string
	streamID, sessionID, runID       string
	events                           chan *pb.RecordEnvelope
	stopping, done                   chan struct{}
	stopOnce                         sync.Once
	workers                          sync.WaitGroup
	seq                              uint64 // Written by one turn at a time, then by the session finalizer.

	mu           sync.Mutex
	handle       string
	opened       bool
	closed       bool
	started      bool
	active       *turn
	instructions string
	cleanup      pb.CleanupState
	outcome      pb.RunState
	failure      *pb.FailureDetail
	usage        *pb.UsageMetrics
}

type input struct {
	id, commandID, text, content string
	sender                       *pb.ActorRef
}

func newInput(id, commandID string, sender *pb.ActorRef, content string, parts []*pb.InputPart) (input, error) {
	var text []string
	if content != "" {
		text = append(text, content)
	}
	for _, part := range parts {
		switch part.GetKind() {
		case "text":
			text = append(text, part.GetText())
		case "file_ref":
			path := part.GetPath()
			if path == "" {
				return input{}, errors.New("Cursor file_ref requires a path")
			}
			if line := part.GetStartLine(); line > 0 {
				path += ":" + strconv.Itoa(int(line))
				if end := part.GetEndLine(); end > line {
					path += "-" + strconv.Itoa(int(end))
				}
			}
			text = append(text, "File: "+strings.TrimSpace(part.GetLabel()+" "+path))
		default:
			return input{}, unsupported(driverRefusal(fmt.Sprintf("input part kind %q", part.GetKind())))
		}
	}
	prompt := strings.Join(text, "\n")
	if strings.ContainsRune(prompt, 0) {
		return input{}, errors.New("Cursor input contains a NUL byte")
	}
	if content == "" {
		content = prompt
	}
	return input{id: id, commandID: commandID, sender: proto.CloneOf(sender), text: prompt, content: content}, nil
}

type turn struct {
	id     string
	input  input
	stop   chan struct{}
	done   chan struct{}
	cancel context.CancelFunc

	// Protected by session.mu.
	completing bool
	stopReason string
	force      bool

	// Written by the reader and consumed after it exits.
	result        *frame
	streamError   *pb.FailureDetail
	reportedModel string
	streamedText  bool
	snapshotText  bool

	cleanup pb.CleanupState // Set before closing done.
}

func (s *session) StreamID() string                               { return s.streamID }
func (s *session) Events() <-chan *pb.RecordEnvelope              { return s.events }
func (s *session) EffectiveCapabilities() *pb.RuntimeCapabilities { return capabilities() }

func (s *session) NativeSessionHandle() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.handle
}

func (s *session) Deliver(ctx context.Context, commandID string, sender *pb.ActorRef, cmd *pb.DeliverInputCommand) (*pb.CommandResult, error) {
	res := &pb.CommandResult{CommandId: commandID, RunId: s.runID, ProcessedAt: timestamppb.Now()}
	mode := cmd.GetMode()
	switch mode {
	case pb.DeliveryMode_DELIVERY_MODE_UNSPECIFIED, pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE,
		pb.DeliveryMode_DELIVERY_MODE_AFTER_TURN, pb.DeliveryMode_DELIVERY_MODE_INTERRUPT:
	default:
		return refuse(res, pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED,
			pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, driverRefusal("input injection into an active turn")), nil
	}
	next, err := newInput(cmd.GetInputId(), commandID, sender, cmd.GetContent(), cmd.GetParts())
	if err != nil {
		return refuse(res, pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED,
			pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, err.Error()), nil
	}
	if next.text == "" {
		return refuse(res, pb.DeliveryStatus_DELIVERY_STATUS_FAILED,
			pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, "Cursor input is empty"), nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.isClosing() {
		return refuse(res, pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_NO_ACTIVE_TURN,
			pb.FailureCode_FAILURE_CODE_INTERNAL, "Cursor session is closed"), nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	status := pb.DeliveryStatus_DELIVERY_STATUS_STARTED
	if prior := s.active; prior != nil {
		interrupt := mode == pb.DeliveryMode_DELIVERY_MODE_INTERRUPT
		if !prior.completing {
			if !interrupt {
				return busy(res), nil
			}
			s.stopTurn(prior, "Cursor turn interrupted by new input", false)
			status = pb.DeliveryStatus_DELIVERY_STATUS_INTERRUPTED_AND_STARTED
		}
		s.mu.Unlock()
		err = waitFor(ctx, prior.done)
		s.mu.Lock()
		if err != nil {
			if status == pb.DeliveryStatus_DELIVERY_STATUS_INTERRUPTED_AND_STARTED {
				return refuse(res, pb.DeliveryStatus_DELIVERY_STATUS_ABORT_PENDING,
					pb.FailureCode_FAILURE_CODE_TIMEOUT, "Cursor turn cleanup is pending"), nil
			}
			return nil, err
		}
		if s.isClosing() {
			if s.failure != nil {
				res.DeliveryStatus = pb.DeliveryStatus_DELIVERY_STATUS_FAILED
				res.Failure = proto.CloneOf(s.failure)
				return res, nil
			}
			return refuse(res, pb.DeliveryStatus_DELIVERY_STATUS_FAILED,
				pb.FailureCode_FAILURE_CODE_CANCELLED, "Cursor session closed before delivery"), nil
		}
		if s.active != nil {
			return busy(res), nil
		}
	}
	if s.started && s.handle == "" {
		return refuse(res, pb.DeliveryStatus_DELIVERY_STATUS_FAILED,
			pb.FailureCode_FAILURE_CODE_RESUME_UNSAFE, "Cursor did not report a session ID to resume"), nil
	}
	if err := s.startTurn(ctx, next); err != nil {
		return refuse(res, pb.DeliveryStatus_DELIVERY_STATUS_FAILED,
			pb.FailureCode_FAILURE_CODE_PROCESS_CRASHED, err.Error()), nil
	}
	res.Accepted, res.DeliveryStatus = true, status
	return res, nil
}

func refuse(res *pb.CommandResult, status pb.DeliveryStatus, code pb.FailureCode, message string) *pb.CommandResult {
	res.DeliveryStatus = status
	res.Failure = &pb.FailureDetail{Code: code, Message: message}
	return res
}

func busy(res *pb.CommandResult) *pb.CommandResult {
	return refuse(res, pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_BUSY,
		pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, driverRefusal("queued input while busy"))
}

func (s *session) isClosing() bool {
	select {
	case <-s.stopping:
		return true
	default:
		return s.closed
	}
}

func (s *session) Abort(ctx context.Context, reason string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if reason == "" {
		reason = "Cursor turn aborted"
	}
	s.mu.Lock()
	active := s.active
	if active != nil {
		s.stopTurn(active, reason, false)
	}
	s.mu.Unlock()
	if active == nil {
		return nil
	}
	if err := waitFor(ctx, active.done); err != nil {
		return err
	}
	if active.cleanup != pb.CleanupState_CLEANUP_STATE_CONFIRMED {
		return fmt.Errorf("Cursor process cleanup: %s", active.cleanup)
	}
	return nil
}

func (s *session) Withdraw(context.Context, string) error {
	return unsupported(driverRefusal("queued input"))
}

func (s *session) AnswerInteraction(context.Context, *pb.AnswerInteractionCommand) error {
	return unsupported(driverRefusal("host-mediated interactions"))
}

func (s *session) Close(ctx context.Context, force bool) pb.CleanupState {
	s.mu.Lock()
	if s.active != nil {
		s.stopTurn(s.active, "Cursor session closed", force)
	}
	finalize := !s.closed && s.active == nil
	if finalize {
		s.closed = true
	}
	s.stopOnce.Do(func() { close(s.stopping) })
	s.mu.Unlock()
	if finalize {
		s.finish()
	}
	if waitFor(ctx, s.done) != nil {
		return pb.CleanupState_CLEANUP_STATE_TIMEOUT
	}
	s.workers.Wait()
	return s.cleanup
}

// The caller holds s.mu so a concurrent command sees either an idle session
// or a started subprocess with an installed stop path.
func (s *session) startTurn(ctx context.Context, next input) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	args := []string{"-p", "--output-format", "stream-json", "--stream-partial-output", "--force"}
	for _, option := range []struct{ flag, value string }{{"--model", s.model}, {"--resume", s.handle}} {
		if strings.HasPrefix(option.value, "-") {
			args = append(args, option.flag+"="+option.value)
		} else if option.value != "" {
			args = append(args, option.flag, option.value)
		}
	}
	prompt := next.text
	if s.instructions != "" {
		if strings.ContainsRune(s.instructions, 0) {
			return unsupported("Cursor instructions contain a NUL byte")
		}
		prompt = s.instructions + "\n\n" + prompt
	}
	args = append(args, "--", prompt)

	processCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	cmd := s.driver.command(processCtx, s.path, args...)
	cmd.Dir = s.workdir
	cmd.Env = append(cmd.Environ(), s.env...)
	// Use an owned pipe so Wait cannot close stdout while frames are being read.
	stdout, childOut, err := os.Pipe()
	if err != nil {
		cancel()
		return fmt.Errorf("open Cursor stdout: %w", err)
	}
	defer childOut.Close()
	cmd.Stdout = childOut
	stderr := runtimes.CaptureStderr(cmd, cleanupGrace)
	if err := startProcess(cmd); err != nil {
		cancel()
		_ = stdout.Close()
		return fmt.Errorf("start Cursor: %w", err)
	}
	active := &turn{id: uuid.NewString(), input: next, stop: make(chan struct{}), done: make(chan struct{}), cancel: cancel}
	s.active, s.started = active, true
	s.instructions = ""
	s.workers.Go(func() { s.runTurn(active, cmd, stdout, stderr) })
	return nil
}

// stopTurn holds s.mu. Cleanup belongs to runTurn even if the caller times out.
func (s *session) stopTurn(t *turn, reason string, force bool) {
	if !t.completing && t.stopReason == "" {
		t.stopReason, t.force = reason, force
		close(t.stop)
	}
}

func (s *session) runTurn(t *turn, cmd *exec.Cmd, stdout *os.File, stderr *runtimes.StderrTail) {
	defer close(t.done)
	defer t.cancel()
	defer stdout.Close()
	var workers sync.WaitGroup
	waited, read := make(chan error, 1), make(chan error, 1)
	workers.Go(func() { waited <- cmd.Wait() })
	workers.Go(func() { read <- s.readTurn(t, stdout) })

	var waitErr, readErr error
	var exited, drained bool
	select {
	case waitErr = <-waited:
		exited = true
	case readErr = <-read:
		drained = true
	case <-t.stop:
	}
	if drained && !exited && readErr == nil {
		// EOF can precede process exit. Allow the normal exit status to arrive.
		timer := time.NewTimer(cleanupGrace)
		select {
		case waitErr = <-waited:
			exited = true
		case <-t.stop:
		case <-timer.C:
		}
		timer.Stop()
	}
	s.mu.Lock()
	grace := cleanupGrace
	if t.force {
		grace = 0
	}
	s.mu.Unlock()
	cleanup := procgroup.Terminate(cmd, grace)
	t.cleanup = cleanup
	if !exited {
		if cleanup != pb.CleanupState_CLEANUP_STATE_CONFIRMED {
			t.cancel()
		}
		waitErr = <-waited
	}
	if cleanup != pb.CleanupState_CLEANUP_STATE_CONFIRMED {
		if err := stdout.SetReadDeadline(time.Now().Add(cleanupGrace)); err != nil {
			_ = stdout.Close()
		}
	}
	if !drained {
		readErr = <-read
	}
	workers.Wait()

	s.mu.Lock()
	t.completing = true
	state, failure := t.outcome(waitErr, readErr, cleanup, stderr)
	failure = s.diagnostics.Failure(failure)
	s.outcome, s.failure, s.cleanup = state, proto.CloneOf(failure), cleanup
	s.mu.Unlock()

	s.completeTurn(t, state, failure)

	s.mu.Lock()
	s.active = nil
	finalize := s.isClosing() || state == pb.RunState_RUN_STATE_FAILED
	if finalize {
		s.closed = true
	}
	s.mu.Unlock()
	if finalize {
		s.finish()
	}
}

func (t *turn) outcome(waitErr, readErr error, cleanup pb.CleanupState, stderr *runtimes.StderrTail) (pb.RunState, *pb.FailureDetail) {
	failed := pb.RunState_RUN_STATE_FAILED
	crashed := pb.FailureCode_FAILURE_CODE_PROCESS_CRASHED
	switch {
	case cleanup != pb.CleanupState_CLEANUP_STATE_CONFIRMED:
		return failed, &pb.FailureDetail{Code: crashed, Message: "Cursor process tree cleanup could not be confirmed"}
	case t.stopReason != "" && t.result == nil:
		return pb.RunState_RUN_STATE_CANCELLED, &pb.FailureDetail{Code: pb.FailureCode_FAILURE_CODE_CANCELLED, Message: t.stopReason}
	case t.result != nil && (t.result.IsError || strings.HasPrefix(t.result.Subtype, "error") || runtimes.DiagnosticText(t.result.Error) != ""):
		failure := cursorFailure(*t.result)
		failure = runtimes.WithUpstreamDetails(failure, t.streamError)
		failure = runtimes.WithUpstreamDetails(failure, stderr.Failure(pb.FailureCode_FAILURE_CODE_INTERNAL))
		return failed, failure
	case t.result == nil && t.streamError != nil:
		return failed, runtimes.WithUpstreamDetails(t.streamError, stderr.Failure(t.streamError.Code))
	case readErr != nil:
		if upstream := stderr.Failure(crashed); upstream != nil {
			return failed, upstream
		}
		return failed, &pb.FailureDetail{Code: crashed, Message: "Cursor stream interrupted", Evidence: readErr.Error()}
	case t.result == nil:
		if upstream := stderr.Failure(crashed); upstream != nil {
			return failed, upstream
		}
		failure := &pb.FailureDetail{Code: crashed, Message: "Cursor exited without a result frame"}
		if waitErr != nil {
			failure.Evidence = waitErr.Error()
		}
		return failed, failure
	case t.result.Subtype != "success" || waitErr != nil && !errors.Is(waitErr, exec.ErrWaitDelay) && t.stopReason == "":
		if upstream := stderr.Failure(crashed); upstream != nil {
			return failed, upstream
		}
		return failed, &pb.FailureDetail{Code: crashed, Message: "Cursor did not finish successfully"}
	default:
		return pb.RunState_RUN_STATE_SUCCEEDED, nil
	}
}

func waitFor(ctx context.Context, done <-chan struct{}) error {
	select {
	case <-done:
		return nil
	default:
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *session) finish() {
	s.control(nil, &pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_SESSION_CLOSED, CleanupState: s.cleanup})
	s.control(nil, &pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL,
		RunState: s.outcome, Failure: s.failure, Usage: s.usage, CleanupState: s.cleanup})
	close(s.events)
	close(s.done)
}
