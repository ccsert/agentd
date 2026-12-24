package pi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"
	"time"

	"agentd.dev/agentd/internal/runtimes"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	cleanupGrace = 300 * time.Millisecond
	eventBuffer  = 512
)

var (
	_ spi.RuntimeSession    = (*session)(nil)
	_ spi.CompactingSession = (*session)(nil)
)

type session struct {
	streamID, sessionID, runID string
	recording                  bool
	diagnostics                runtimes.DiagnosticScrubber
	stderr                     *runtimes.StderrTail
	events                     chan *pb.RecordEnvelope
	writes                     chan request
	gate                       chan struct{}
	stop, done                 chan struct{}
	workers, lifecycle         sync.WaitGroup

	policy               managedPolicy
	ready                chan struct{}
	managedReady         bool
	pending              map[string]*pendingInteraction
	nativeDialogs        map[string]string
	expired              map[string]struct{}
	interactionTTL       time.Duration
	hostManagesDeadlines bool

	mu                       sync.Mutex
	calls                    map[string]rpcCall
	handle, nativeID, turnID string
	statsID, statsTurnID     string
	wantContextStats         bool
	seq                      uint64
	busy                     bool
	inAgentCycle             bool
	idle                     chan struct{}
	outcome                  pb.RunState
	failure, processFailure  *pb.FailureDetail
	usage                    *pb.UsageMetrics
	model                    modelInfo
	force                    bool
	cleanup                  pb.CleanupState
}

func (s *session) open(ctx context.Context, input userInput, forkSource, workdir string, sb spi.SandboxExecutor) error {
	if err := s.begin(ctx); err != nil {
		return err
	}
	defer s.end()
	state, err := s.getState(ctx)
	if err != nil {
		return err
	}
	if state.ID == "" && state.File == "" {
		return errors.New("Pi get_state returned no session ID or file")
	}
	if forkSource != "" {
		if err := verifyFork(state, forkSource, workdir, sb); err != nil {
			return err
		}
	}
	if err := s.awaitManaged(ctx); err != nil {
		return err
	}
	if input.message == "" && len(input.images) == 0 {
		return nil
	}
	_, err = s.sendInput(ctx, "", "prompt", input)
	return err
}

func (s *session) StreamID() string { return s.streamID }

func (s *session) NativeSessionHandle() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.handle
}

func (s *session) EffectiveCapabilities() *pb.RuntimeCapabilities { return capabilities() }
func (s *session) Events() <-chan *pb.RecordEnvelope              { return s.events }

func (s *session) begin(ctx context.Context) error {
	select {
	case s.gate <- struct{}{}:
	case <-s.stop:
		return io.ErrClosedPipe
	case <-ctx.Done():
		return ctx.Err()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	select {
	case <-s.stop:
		<-s.gate
		return io.ErrClosedPipe
	default:
		return nil
	}
}

func (s *session) end() {
	<-s.gate
}

func (s *session) setBusy(busy bool) {
	if busy == s.busy {
		return
	}
	if busy {
		s.idle = make(chan struct{})
	} else {
		close(s.idle)
	}
	s.busy = busy
}

func (s *session) stopLocked(force bool, failure *pb.FailureDetail) {
	select {
	case <-s.stop:
	default:
		s.force, s.processFailure = force, failure
		close(s.stop)
	}
}

func (s *session) fail(message string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stopLocked(true, &pb.FailureDetail{Code: pb.FailureCode_FAILURE_CODE_PROCESS_CRASHED, Message: message})
}

func (s *session) Close(ctx context.Context, force bool) pb.CleanupState {
	s.mu.Lock()
	s.stopLocked(force, nil)
	s.mu.Unlock()
	select {
	case <-s.done:
		s.lifecycle.Wait()
		return s.cleanup
	default:
	}
	select {
	case <-s.done:
		s.lifecycle.Wait()
		return s.cleanup
	case <-ctx.Done():
		return pb.CleanupState_CLEANUP_STATE_TIMEOUT
	}
}

type userInput struct {
	id, content, message string
	sender               *pb.ActorRef
	images               []image
}

func newInput(id string, sender *pb.ActorRef, content string, parts []*pb.InputPart) (userInput, error) {
	input := userInput{id: id, sender: proto.CloneOf(sender), content: content}
	var texts, summary []string
	if content != "" {
		texts = append(texts, content)
	}
	for _, part := range parts {
		switch part.GetKind() {
		case "text":
			texts = append(texts, part.GetText())
			summary = append(summary, part.GetText())
		case "file_ref":
			path := part.GetPath()
			if part.GetStartLine() > 0 {
				path += ":" + strconv.Itoa(int(part.GetStartLine()))
				if part.GetEndLine() > part.GetStartLine() {
					path += "-" + strconv.Itoa(int(part.GetEndLine()))
				}
			}
			file := strings.TrimSpace("File: " + strings.TrimSpace(part.GetLabel()+" "+path))
			texts = append(texts, file)
			summary = append(summary, file)
		case "image":
			if part.GetDataBase64() == "" || part.GetMimeType() == "" {
				return userInput{}, unsupported("Pi image input requires base64 data and a MIME type")
			}
			input.images = append(input.images, image{Type: "image", Data: part.GetDataBase64(), MIMEType: part.GetMimeType()})
			summary = append(summary, strings.TrimSpace("Image: "+strings.Join([]string{part.GetLabel(), part.GetMimeType(), ""}, " ")))
		default:
			return userInput{}, unsupported(fmt.Sprintf("Pi input part kind %q", part.GetKind()))
		}
	}
	input.message = strings.Join(texts, "\n")
	if len(input.images) != 0 && input.message == "" {
		// Pi's agent loop expects a user message even for image-only inputs.
		input.message = "See the attached image."
	}
	if content == "" {
		input.content = strings.Join(summary, "\n")
	}
	return input, nil
}

func (s *session) Deliver(ctx context.Context, commandID string, sender *pb.ActorRef, cmd *pb.DeliverInputCommand) (*pb.CommandResult, error) {
	res := &pb.CommandResult{CommandId: commandID, RunId: s.runID, ProcessedAt: timestamppb.Now()}
	input, err := newInput(cmd.GetInputId(), sender, cmd.GetContent(), cmd.GetParts())
	if err != nil {
		return res, err
	}
	if input.message == "" {
		return res, errors.New("Pi input is empty")
	}
	ctx, cancel := context.WithTimeout(ctx, rpcTimeout)
	defer cancel()
	if err := s.begin(ctx); err != nil {
		return res, err
	}
	defer s.end()

	s.mu.Lock()
	busy, idle := s.busy, s.idle
	s.mu.Unlock()
	command, status := "prompt", pb.DeliveryStatus_DELIVERY_STATUS_STARTED
	switch cmd.GetMode() {
	case pb.DeliveryMode_DELIVERY_MODE_NOW:
		if !busy {
			res.DeliveryStatus = pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_NO_ACTIVE_TURN
			return res, nil
		}
		command, status = "steer", pb.DeliveryStatus_DELIVERY_STATUS_INJECTED
	case pb.DeliveryMode_DELIVERY_MODE_AFTER_TURN:
		if busy {
			command, status = "follow_up", pb.DeliveryStatus_DELIVERY_STATUS_QUEUED_NATIVE
		}
	case pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE, pb.DeliveryMode_DELIVERY_MODE_UNSPECIFIED:
		if busy {
			res.DeliveryStatus = pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_BUSY
			return res, nil
		}
	case pb.DeliveryMode_DELIVERY_MODE_INTERRUPT:
		if err := s.abort(ctx); err != nil {
			return res, err
		}
		if busy {
			select {
			case <-idle:
			case <-s.stop:
				return res, io.ErrClosedPipe
			case <-ctx.Done():
				return res, fmt.Errorf("wait for Pi to finish after abort: %w", ctx.Err())
			}
		}
		status = pb.DeliveryStatus_DELIVERY_STATUS_INTERRUPTED_AND_STARTED
	default:
		res.DeliveryStatus = pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED
		return res, nil
	}
	disposition, err := s.sendInput(ctx, commandID, command, input)
	if err != nil {
		res.DeliveryStatus = pb.DeliveryStatus_DELIVERY_STATUS_FAILED
		var rejected *rejectedCall
		if errors.As(err, &rejected) && runtimes.UpstreamObserved(rejected.failure) {
			res.Failure = rejected.failure
			return res, nil
		}
		return res, err
	}
	res.Accepted, res.DeliveryStatus = true, status
	switch disposition {
	case "handled":
		// An extension accepted the input without starting or queuing it.
		res.DeliveryStatus = pb.DeliveryStatus_DELIVERY_STATUS_UNSPECIFIED
	case "queued":
		if command == "prompt" {
			res.DeliveryStatus = pb.DeliveryStatus_DELIVERY_STATUS_QUEUED_NATIVE
		}
	}
	return res, nil
}

type inputResponse struct {
	Disposition string `json:"disposition"`
}

func (s *session) sendInput(ctx context.Context, id, command string, input userInput) (string, error) {
	if command == "prompt" {
		s.mu.Lock()
		s.setBusy(true)
		s.mu.Unlock()
	}
	var resp inputResponse
	err := s.call(ctx, request{ID: id, Type: command, Message: &input.message, Images: input.images}, &input, &resp)
	if command == "prompt" && (err != nil || resp.Disposition == "handled") {
		s.mu.Lock()
		s.setBusy(false)
		s.mu.Unlock()
	}
	return resp.Disposition, err
}

func (s *session) Abort(ctx context.Context, _ string) error {
	ctx, cancel := context.WithTimeout(ctx, rpcTimeout)
	defer cancel()
	if err := s.begin(ctx); err != nil {
		return err
	}
	defer s.end()
	return s.abort(ctx)
}

func (s *session) abort(ctx context.Context) error {
	if err := s.call(ctx, request{Type: "abort"}, nil, nil); err != nil {
		return err
	}
	s.mu.Lock()
	s.finishInteractions("Pi interaction closed by abort")
	s.mu.Unlock()
	return nil
}

func (s *session) Withdraw(_ context.Context, _ string) error {
	return unsupported("Pi does not support withdrawing individual inputs")
}

func (s *session) Compact(ctx context.Context, commandID, instructions string) (*pb.CommandResult, error) {
	result := &pb.CommandResult{CommandId: commandID, RunId: s.runID, ProcessedAt: timestamppb.Now()}
	if err := s.begin(ctx); err != nil {
		return result, err
	}
	defer s.end()
	err := s.call(ctx, request{ID: commandID, Type: "compact", CustomInstructions: instructions}, nil, nil)
	result.Accepted = err == nil
	var rejected *rejectedCall
	if errors.As(err, &rejected) && runtimes.UpstreamObserved(rejected.failure) {
		result.DeliveryStatus = pb.DeliveryStatus_DELIVERY_STATUS_FAILED
		result.Failure = rejected.failure
		return result, nil
	}
	return result, err
}

func (s *session) inputAccepted(call rpcCall) {
	input := call.input
	event := &pb.SemanticEvent{Kind: pb.SemanticEventKind_SEMANTIC_EVENT_KIND_USER_INPUT, Text: input.content, Sender: input.sender}
	if input.id != "" {
		event.Attributes = map[string]string{"input_id": input.id}
	}
	s.emitSemantic(event)
}

func (s *session) sessionOpened(raw json.RawMessage) {
	var info sessionInfo
	if json.Unmarshal(raw, &info) != nil || (info.File == "" && info.ID == "") {
		return
	}
	s.nativeID, s.handle = info.ID, info.File
	if info.Model != nil {
		if info.Model.ID != "" {
			s.model.ID = info.Model.ID
		}
		if info.Model.Provider != "" {
			s.model.Provider = info.Model.Provider
		}
		s.model.ContextWindow = info.Model.ContextWindow
	}
	if s.handle == "" {
		s.handle = info.ID
	}
	s.setBusy(info.Streaming)
	s.emitControl(&pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_SESSION_OPENED, Capabilities: capabilities()})
}
