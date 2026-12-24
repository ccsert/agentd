package claude

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"agentd.dev/agentd/internal/procgroup"
	"agentd.dev/agentd/internal/runtimes"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	writeLimit = 2 * time.Second
	closeGrace = 400 * time.Millisecond
)

var (
	_         spi.RuntimeSession = (*session)(nil)
	errClosed                    = errors.New("Claude session is closing")
)

type session struct {
	cmd         *exec.Cmd
	sandboxProc spi.ManagedProcess
	stdin       io.WriteCloser
	events    chan *pb.RecordEnvelope
	eventsMu  sync.RWMutex
	stopping  chan struct{}
	done      chan struct{}
	closeOnce sync.Once
	force     bool // published by closing stopping
	wasBusy   bool // published by closing stopping
	busy      atomic.Bool
	wg        sync.WaitGroup
	cleanup   pb.CleanupState // published by closing done

	streamID, sessionID, runID string
	resuming, hostMode         bool
	approvalMode               string
	mcpPolicy                  *mcpPolicy
	verifying                  bool
	startup                    *startupExchange
	lockedTools                spi.LockedMCPToolPolicy
	diagnostics                runtimes.DiagnosticScrubber
	stderr                     runtimes.StderrTail
	modelID, providerID        string

	// mu protects protocol ordering, state and all stdin writes.
	mu           sync.Mutex
	nativeID     string
	opened       bool
	seq          uint64
	turnID       string
	active       *input
	queue        []input
	interruptID  string
	replacement  *interruptDelivery
	interactions map[string]pendingInteraction
	hostIDs      runtimes.InteractionIDs
	wireByHost   map[string]string
	projection   projection
	lastState    pb.RunState
	lastFailure  *pb.FailureDetail
	authRetries  int
	authStopped  bool
	finished     bool
	parked       bool
}

func startSession(ctx context.Context, cmd *exec.Cmd, spec *pb.RunSpec, config, tempDir string, policy *mcpPolicy) (*session, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	initial, err := newInput("", spec.GetInputId(), spec.GetSender(), spec.GetPrompt(), spec.GetInputParts())
	if err != nil {
		return nil, &spi.StartupError{Code: pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, Message: err.Error()}
	}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, fmt.Errorf("open Claude stdin: %w", err)
	}
	stdout, childOut, err := os.Pipe()
	if err != nil {
		_ = stdin.Close()
		return nil, fmt.Errorf("open Claude stdout: %w", err)
	}
	stderr, childErr, err := os.Pipe()
	if err != nil {
		_ = stdin.Close()
		_ = stdout.Close()
		_ = childOut.Close()
		return nil, fmt.Errorf("open Claude stderr: %w", err)
	}
	cmd.Stdout, cmd.Stderr = childOut, childErr
	procgroup.Configure(cmd)
	err = cmd.Start()
	if err == nil {
		if assignErr := procgroup.Assign(cmd); assignErr != nil {
			procgroup.Terminate(cmd, 0)
			_ = cmd.Wait()
			err = fmt.Errorf("isolate Claude process tree: %w", assignErr)
		}
	}
	_ = childOut.Close()
	_ = childErr.Close()
	if err != nil {
		_ = stdin.Close()
		_ = stdout.Close()
		_ = stderr.Close()
		return nil, fmt.Errorf("start Claude: %w", err)
	}

	nativeID := spec.GetNativeSessionHandle()
	if spec.GetForkSession() {
		nativeID = ""
	}
	s := &session{
		cmd: cmd, stdin: stdin.(*os.File), events: make(chan *pb.RecordEnvelope, 256),
		stopping: make(chan struct{}), done: make(chan struct{}),
		streamID: uuid.NewString(), sessionID: spec.GetSessionId(), runID: spec.GetRunId(),
		resuming: spec.GetNativeSessionHandle() != "", nativeID: nativeID,
		lockedTools:  spi.NewLockedMCPToolPolicy(spec),
		approvalMode: spec.GetApprovalMode(), mcpPolicy: policy, verifying: policy != nil,
		hostMode: spi.EffectiveUserQuestionsMode(spec) == "host", interactions: make(map[string]pendingInteraction),
		diagnostics: runtimes.NewDiagnosticScrubber(spec),
		modelID:     spec.GetModel(), providerID: spec.GetModelProvider().GetProviderId(),
	}
	out, errOut := &drainablePipe{ReadCloser: stdout}, &drainablePipe{ReadCloser: stderr}
	waited := make(chan error, 1)
	read := make(chan error, 1)
	diagnostics := make(chan error, 1)
	s.wg.Go(func() { waited <- cmd.Wait() })
	s.wg.Go(func() {
		defer stdout.Close()
		read <- s.readFrames(out)
	})
	s.wg.Go(func() {
		defer stderr.Close()
		_, err := io.Copy(&s.stderr, errOut)
		diagnostics <- err
	})
	s.wg.Go(func() { s.supervise(out, errOut, waited, read, diagnostics, config, tempDir) })

	return finishClaudeStart(ctx, s, spec, initial, policy)
}

func startSandboxSession(ctx context.Context, sb spi.SandboxExecutor, executable string, args []string, env map[string]string, spec *pb.RunSpec, config string, policy *mcpPolicy) (*session, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	initial, err := newInput("", spec.GetInputId(), spec.GetSender(), spec.GetPrompt(), spec.GetInputParts())
	if err != nil {
		return nil, &spi.StartupError{Code: pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, Message: err.Error()}
	}
	proc, err := sb.StartProcess(ctx, spi.SandboxProcessSpec{
		Binary: executable, Args: args, Dir: sb.Workdir(), Env: env,
	})
	if err != nil {
		return nil, fmt.Errorf("start sandboxed Claude: %w", err)
	}
	nativeID := spec.GetNativeSessionHandle()
	if spec.GetForkSession() {
		nativeID = ""
	}
	s := &session{
		sandboxProc: proc, stdin: proc.Stdin(), events: make(chan *pb.RecordEnvelope, 256),
		stopping: make(chan struct{}), done: make(chan struct{}),
		streamID: uuid.NewString(), sessionID: spec.GetSessionId(), runID: spec.GetRunId(),
		resuming: spec.GetNativeSessionHandle() != "", nativeID: nativeID,
		lockedTools:  spi.NewLockedMCPToolPolicy(spec),
		approvalMode: spec.GetApprovalMode(), mcpPolicy: policy, verifying: policy != nil,
		hostMode: spi.EffectiveUserQuestionsMode(spec) == "host", interactions: make(map[string]pendingInteraction),
		diagnostics: runtimes.NewDiagnosticScrubber(spec),
		modelID:     spec.GetModel(), providerID: spec.GetModelProvider().GetProviderId(),
	}
	out, errOut := &drainablePipe{ReadCloser: proc.Stdout()}, &drainablePipe{ReadCloser: proc.Stderr()}
	waited := make(chan error, 1)
	read := make(chan error, 1)
	diagnostics := make(chan error, 1)
	s.wg.Go(func() { waited <- proc.Wait() })
	s.wg.Go(func() {
		defer proc.Stdout().Close()
		read <- s.readFrames(out)
	})
	s.wg.Go(func() {
		defer proc.Stderr().Close()
		_, err := io.Copy(&s.stderr, errOut)
		diagnostics <- err
	})
	s.wg.Go(func() { s.supervise(out, errOut, waited, read, diagnostics, config, "") })

	return finishClaudeStart(ctx, s, spec, initial, policy)
}

func finishClaudeStart(ctx context.Context, s *session, spec *pb.RunSpec, initial input, policy *mcpPolicy) (*session, error) {
	var err error
	if policy != nil {
		if err := policy.verify(ctx, s); err != nil {
			s.Close(context.WithoutCancel(ctx), true)
			return nil, err
		}
	}
	s.mu.Lock()
	if policy != nil {
		s.verifying, s.startup = false, nil
		err = ctx.Err()
		if err == nil && s.isStopping() {
			err = errClosed
		}
		if err == nil {
			s.openSession()
		}
	} else {
		err = s.write(ctx, newControlRequest("initialize", initializeID))
	}
	if err == nil && (spec.GetPrompt() != "" || len(spec.GetInputParts()) != 0) {
		err = s.startTurn(ctx, initial)
	}
	s.mu.Unlock()
	if err != nil {
		s.Close(context.WithoutCancel(ctx), true)
		return nil, fmt.Errorf("initialize Claude stream: %w", err)
	}
	return s, nil
}

func (s *session) StreamID() string { return s.streamID }
func (s *session) Events() <-chan *pb.RecordEnvelope {
	s.eventsMu.RLock()
	defer s.eventsMu.RUnlock()
	return s.events
}
func (s *session) EffectiveCapabilities() *pb.RuntimeCapabilities {
	capabilities := defaultCapabilities()
	capabilities.SupportsUserQuestions = s.hostMode
	return capabilities
}
func (s *session) NativeSessionHandle() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.nativeID
}

func (s *session) requestClose(force bool) {
	s.closeOnce.Do(func() {
		s.force = force
		s.wasBusy = s.busy.Load()
		// Unblock an in-flight stdin write before the supervisor takes mu.
		_ = runtimes.SetWriteDeadline(s.stdin, time.Now())
		close(s.stopping)
	})
}

func (s *session) Close(ctx context.Context, force bool) pb.CleanupState {
	s.requestClose(force)
	select {
	case <-s.done:
		s.wg.Wait()
		return s.cleanup
	default:
	}
	select {
	case <-s.done:
		s.wg.Wait()
		return s.cleanup
	case <-ctx.Done():
		return pb.CleanupState_CLEANUP_STATE_TIMEOUT
	}
}

type drainablePipe struct {
	io.ReadCloser
	draining atomic.Bool
}

func (p *drainablePipe) drain() {
	p.draining.Store(true)
	_ = runtimes.SetReadDeadline(p.ReadCloser, time.Now().Add(closeGrace))
}

func (p *drainablePipe) Read(buf []byte) (int, error) {
	if p.draining.Load() {
		// Refresh after record backpressure. The deadline only bounds an idle pipe.
		_ = runtimes.SetReadDeadline(p.ReadCloser, time.Now().Add(closeGrace))
	}
	return p.ReadCloser.Read(buf)
}

func (s *session) supervise(stdout, stderr *drainablePipe, waited, read <-chan error, diagnostics <-chan error, config, tempDir string) {
	defer close(s.done)
	var waitErr, readErr error
	var exited, drained, requested bool
	select {
	case waitErr = <-waited:
		exited = true
	case readErr = <-read:
		drained = true
	case <-s.stopping:
	}
	select {
	case <-s.stopping:
		requested = !exited
	default:
	}
	if requested {
		s.denyPending()
	}
	_ = s.stdin.Close()
	if !exited && (!requested || !s.force) {
		timer := time.NewTimer(closeGrace)
		select {
		case waitErr = <-waited:
			exited = true
		case <-timer.C:
		}
		timer.Stop()
	}

	// Keep Wait independent of the pipes. A descendant may still hold them
	// open after the CLI has exited, so clean up the group before draining.
	exitedBeforeTermination := exited
	if s.sandboxProc != nil {
		s.cleanup = s.sandboxProc.Terminate(closeGrace)
	} else {
		s.cleanup = terminateClaudeGroup(s.cmd, closeGrace)
	}
	if !exited {
		waitErr = <-waited
	}
	stdout.drain()
	stderr.drain()
	if !drained {
		readErr = <-read
	}
	stderrErr := <-diagnostics
	if s.cleanup == pb.CleanupState_CLEANUP_STATE_CONFIRMED &&
		(errors.Is(readErr, os.ErrDeadlineExceeded) || errors.Is(stderrErr, os.ErrDeadlineExceeded)) {
		s.cleanup = pb.CleanupState_CLEANUP_STATE_UNKNOWN
	}
	if config != "" {
		if err := os.Remove(config); err != nil && !errors.Is(err, os.ErrNotExist) {
			s.cleanup = pb.CleanupState_CLEANUP_STATE_UNKNOWN
		}
	}

	if tempDir != "" {
		if err := os.RemoveAll(tempDir); err != nil {
			s.cleanup = pb.CleanupState_CLEANUP_STATE_UNKNOWN
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	failure := s.lastFailure
	state := s.lastState
	if state == pb.RunState_RUN_STATE_UNSPECIFIED {
		state = pb.RunState_RUN_STATE_SUCCEEDED
	}
	switch {
	case s.authStopped:
		// Preserve the authentication failure if the CLI exits during teardown.
	case requested && s.wasBusy && !(exitedBeforeTermination && waitErr != nil):
		state = pb.RunState_RUN_STATE_CANCELLED
		failure = &pb.FailureDetail{Code: pb.FailureCode_FAILURE_CODE_CANCELLED, Message: "Claude session closed during a turn"}
	case exitedBeforeTermination && waitErr != nil || !requested && (waitErr != nil || readErr != nil || s.active != nil):
		evidence := strings.TrimSpace(s.stderr.Text())
		failure = s.failure(evidence, pb.FailureCode_FAILURE_CODE_PROCESS_CRASHED)
		failure = runtimes.WithUpstreamDetails(failure, s.lastFailure)
		if s.lastFailure != nil && failure.Code == pb.FailureCode_FAILURE_CODE_PROCESS_CRASHED && !runtimes.UpstreamObserved(failure) {
			failure = proto.CloneOf(s.lastFailure)
		}
		if failure.Code == pb.FailureCode_FAILURE_CODE_PROCESS_CRASHED {
			switch {
			case waitErr != nil:
				failure.Message = waitErr.Error()
			case readErr != nil:
				failure.Message = readErr.Error()
			}
		}
		state = pb.RunState_RUN_STATE_FAILED
	case failure != nil:
		state = pb.RunState_RUN_STATE_FAILED
	}
	if s.parked {
		s.finished = true
		return
	}
	s.finishInteractionRequests("Claude session closed")
	s.terminal(&pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL,
		RunState: state, Failure: failure, CleanupState: s.cleanup})
	s.terminal(&pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_SESSION_CLOSED, CleanupState: s.cleanup})
	s.finished = true
	close(s.events)
}

// isStopping requires mu.
func (s *session) isStopping() bool {
	if s.finished {
		return true
	}
	select {
	case <-s.stopping:
		return true
	default:
		return false
	}
}

func (s *session) write(ctx context.Context, frame any) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	deadline := time.Now().Add(writeLimit)
	if end, ok := ctx.Deadline(); ok && end.Before(deadline) {
		deadline = end
	}
	if err := runtimes.SetWriteDeadline(s.stdin, deadline); err != nil {
		return fmt.Errorf("set Claude stdin deadline: %w", err)
	}
	raw, err := json.Marshal(frame)
	if err != nil {
		return fmt.Errorf("encode Claude frame: %w", err)
	}
	if _, err := s.stdin.Write(append(raw, '\n')); err != nil {
		// A partial write leaves the NDJSON stream unusable.
		_ = s.stdin.Close()
		return fmt.Errorf("write Claude frame: %w", err)
	}
	return nil
}

func (s *session) readFrames(stdout io.Reader) error {
	reader := bufio.NewReaderSize(stdout, 32*1024)
	for {
		line, tooLarge, err := readLine(reader)
		if len(line) != 0 || tooLarge {
			s.mu.Lock()
			frameErr := s.handleFrame(line, tooLarge)
			stopping := s.isStopping()
			s.mu.Unlock()
			if frameErr != nil && !stopping {
				return frameErr
			}
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("read Claude stdout: %w", err)
		}
	}
}

func (s *session) envelope(parent string) *pb.RecordEnvelope {
	rec := &pb.RecordEnvelope{
		StreamId: s.streamID, SessionId: s.sessionID, RunId: s.runID, TurnId: s.turnID,
		NativeSessionId: s.nativeID, ObservedAt: timestamppb.Now(), Seq: s.seq + 1,
	}
	if parent != "" {
		rec.AgentPath = s.projection.agentPath(parent)
	}
	return rec
}

func (s *session) emit(rec *pb.RecordEnvelope) {
	select {
	case s.events <- rec:
		s.seq++
		return
	default:
	}
	select {
	case s.events <- rec:
		s.seq++
	case <-s.stopping:
		// Close must also work if the caller stopped consuming records.
	}
}

func (s *session) control(parent string, event *pb.ControlEvent) {
	rec := s.envelope(parent)
	rec.Payload = &pb.RecordEnvelope_ControlEvent{ControlEvent: proto.CloneOf(event)}
	s.emit(rec)
}

func (s *session) terminal(event *pb.ControlEvent) {
	rec := s.envelope("")
	rec.Payload = &pb.RecordEnvelope_ControlEvent{ControlEvent: event}
	select {
	case s.events <- rec:
	case <-s.stopping:
		// Keep the terminal evidence available even to a stalled consumer.
		select {
		case s.events <- rec:
		default:
			select {
			case <-s.events:
			default:
			}
			s.events <- rec
		}
	}
	s.seq++
}

func (s *session) semantic(parent string, event *pb.SemanticEvent) {
	rec := s.envelope(parent)
	rec.SpanId = event.GetToolCallId()
	rec.Payload = &pb.RecordEnvelope_SemanticEvent{SemanticEvent: event}
	s.emit(rec)
}
