package dsh

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path"
	"sync"
	"sync/atomic"
	"time"

	"agentd.dev/agentd/internal/runtimes"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type command struct {
	open               bool
	text, inputID, cwd string
	sender             *pb.ActorRef
	answer             *pb.AnswerInteractionCommand
	reply              chan error
}

type request struct {
	JSONRPC string `json:"jsonrpc"`
	ID      string `json:"id"`
	Method  string `json:"method"`
	Params  any    `json:"params,omitempty"`
}

type session struct {
	stream, runID, sessionID, handle, model, effort, approval, questions string
	ttl                                                                  time.Duration
	hostDeadline, persistent, resume, sandbox                            bool
	events                                                               chan *pb.RecordEnvelope
	stop, done                                                           chan struct{}
	once                                                                 sync.Once
	forced                                                               atomic.Bool
	lifecycle                                                            sync.WaitGroup
	cleanup                                                              pb.CleanupState
	commands                                                             chan command
	writes                                                               chan any

	// Owned by run.
	waiting                     command
	method, rpcID, turn, reason string
	seq                         uint64
	state                       pb.RunState
	failure                     *pb.FailureDetail
	usage                       *pb.UsageMetrics
	window                      int64
	paths                       map[string][]string
	pending                     map[string]*interaction
	models                      map[string]string
}

func newSession(req spi.OpenRequest, handle string, persistent bool) *session {
	spec := req.Spec
	model := spec.GetModel()
	if model == "" {
		model = "deepseek-flash"
	}
	return &session{
		stream: uuid.NewString(), runID: spec.GetRunId(), sessionID: spec.GetSessionId(), handle: handle, model: model, effort: spec.GetReasoningEffort(),
		persistent: persistent, resume: spec.GetNativeSessionHandle() != "", approval: spec.GetApprovalMode(), questions: spi.EffectiveUserQuestionsMode(spec),
		ttl: time.Duration(spec.GetInteractionTimeoutSeconds()) * time.Second, hostDeadline: req.HostManagesInteractionDeadlines,
		events: make(chan *pb.RecordEnvelope, 1026), stop: make(chan struct{}), done: make(chan struct{}), writes: make(chan any, 64), commands: make(chan command),
		paths: map[string][]string{handle: nil}, pending: make(map[string]*interaction), models: make(map[string]string),
		state: pb.RunState_RUN_STATE_SUCCEEDED,
	}
}

func (s *session) StreamID() string { return s.stream }

func (s *session) NativeSessionHandle() string { return s.handle }

func (s *session) EffectiveCapabilities() *pb.RuntimeCapabilities { return capabilities(s.persistent) }

func (s *session) Events() <-chan *pb.RecordEnvelope { return s.events }

func (s *session) shutdown(force bool) {
	if force {
		s.forced.Store(true)
	}
	s.once.Do(func() { close(s.stop) })
}

func (s *session) Close(ctx context.Context, force bool) pb.CleanupState {
	s.shutdown(force)
	select {
	case <-ctx.Done():
		return pb.CleanupState_CLEANUP_STATE_UNKNOWN
	case <-s.done:
		s.lifecycle.Wait()
		return s.cleanup
	}
}

func (s *session) Abort(ctx context.Context, _ string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.shutdown(true)
	return nil
}

func (s *session) Withdraw(context.Context, string) error { return unsupported("withdrawal") }

var errBusy = errors.New("DSH session is busy")

func (s *session) call(ctx context.Context, c command) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	c.reply = make(chan error, 1)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-s.stop:
		return io.ErrClosedPipe
	case s.commands <- c:
	}
	select {
	case err := <-c.reply:
		return err
	case <-ctx.Done():
		s.shutdown(true)
		return ctx.Err()
	case <-s.stop:
		select {
		case err := <-c.reply:
			return err
		default:
			return io.ErrClosedPipe
		}
	}
}

func (s *session) Deliver(ctx context.Context, id string, sender *pb.ActorRef, input *pb.DeliverInputCommand) (*pb.CommandResult, error) {
	result := &pb.CommandResult{CommandId: id, RunId: s.runID, ProcessedAt: timestamppb.Now()}
	if len(input.GetParts()) > 0 || input.GetContent() == "" || input.GetMode() == pb.DeliveryMode_DELIVERY_MODE_INTERRUPT || input.GetMode() == pb.DeliveryMode_DELIVERY_MODE_NOW {
		result.DeliveryStatus = pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED
		return result, nil
	}
	err := s.call(ctx, command{text: input.GetContent(), inputID: input.GetInputId(), sender: sender})
	if errors.Is(err, errBusy) {
		result.DeliveryStatus = pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_BUSY
		return result, nil
	}
	if err != nil {
		return result, err
	}
	result.Accepted = true
	result.DeliveryStatus = pb.DeliveryStatus_DELIVERY_STATUS_STARTED
	return result, nil
}

func (s *session) AnswerInteraction(ctx context.Context, input *pb.AnswerInteractionCommand) error {
	if input == nil {
		return errors.New("missing DSH interaction answer")
	}
	return s.call(ctx, command{answer: input})
}

func (s *session) send(msg any) {
	select {
	case s.writes <- msg:
	default:
		s.fail("DSH SDK write queue exhausted")
	}
}

func (s *session) rpc(method string, params any) {
	s.method, s.rpcID = method, uuid.NewString()
	s.send(request{JSONRPC: "2.0", ID: s.rpcID, Method: method, Params: params})
}

func (s *session) dispatch(c command) {
	if c.answer != nil {
		c.reply <- s.answer(c.answer)
		return
	}
	if s.method != "" {
		c.reply <- errBusy
		return
	}
	s.waiting = c
	if c.open {
		s.rpc("initialize", struct {
			CWD          string          `json:"cwd"`
			Provider     string          `json:"provider"`
			Model        string          `json:"model"`
			Effort       string          `json:"reasoningEffort,omitempty"`
			Approval     bool            `json:"approvalRequests"`
			Capabilities map[string]bool `json:"capabilities"`
		}{c.cwd, provider, s.model, s.effort, true, map[string]bool{"userQuestions": true}})
		return
	}
	s.prompt()
}

func (s *session) prompt() {
	if s.waiting.text == "" {
		s.reply(nil)
		return
	}
	s.reason = ""
	s.state, s.failure = pb.RunState_RUN_STATE_RUNNING, nil
	s.turn = uuid.NewString()
	s.rpc("session/prompt", struct {
		ID     string              `json:"sessionId"`
		Blocks []map[string]string `json:"contentBlocks"`
	}{s.handle, []map[string]string{{"type": "text", "text": s.waiting.text}}})
}

func (s *session) reply(err error) {
	if s.waiting.reply != nil {
		s.waiting.reply <- err
	}
	s.waiting = command{}
}

type frame struct {
	JSONRPC           string
	Method            string
	ID, Result, Error json.RawMessage
	Params            notification
}

func (s *session) receive(line string) {
	var f frame
	if json.Unmarshal([]byte(line), &f) != nil || f.JSONRPC != "2.0" {
		s.fail("invalid DSH SDK frame")
		return
	}
	if f.Method != "" {
		s.notification(f, line)
		return
	}
	var id string
	if json.Unmarshal(f.ID, &id) != nil || id == "" || id != s.rpcID {
		s.fail("unexpected DSH SDK response")
		return
	}
	method := s.method
	s.method, s.rpcID = "", ""
	s.native(s.handle, method, line)
	var result struct {
		ServerInfo     struct{ Name string }
		CWD, MessageID string
	}
	failed := len(f.Error) > 0 && string(f.Error) != "null" || json.Unmarshal(f.Result, &result) != nil || string(f.Result) == "null"
	if failed {
		if s.resume && (method == "session/resume" || method == "session/working-directory/get") {
			s.reply(&spi.StartupError{Code: pb.FailureCode_FAILURE_CODE_RESUME_REJECTED, Message: "DSH rejected session restoration"})
		}
		s.fail("DSH SDK rejected " + method)
		return
	}
	switch method {
	case "initialize":
		if result.ServerInfo.Name != "deepseek-harness-sdk-runtime" {
			s.fail("unexpected DSH server identity")
			return
		}
		if s.resume {
			s.rpc("session/resume", map[string]string{"sessionId": s.handle})
			return
		}
		fallthrough
	case "session/resume":
		s.rpc("session/working-directory/get", map[string]string{"sessionId": s.handle})
	case "session/working-directory/get":
		if s.sandbox {
			if path.Clean(result.CWD) != path.Clean(s.waiting.cwd) {
				s.fail("DSH session workspace mismatch")
				return
			}
		} else {
			actual, err := os.Stat(result.CWD)
			expected, err2 := os.Stat(s.waiting.cwd)
			if err != nil || err2 != nil || !os.SameFile(actual, expected) {
				s.fail("DSH session workspace mismatch")
				return
			}
		}
		s.control(&pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_SESSION_OPENED, Capabilities: s.EffectiveCapabilities()})
		s.prompt()
	case "session/prompt":
		if result.MessageID == "" {
			s.fail("missing DSH prompt receipt")
			return
		}
		s.semantic(s.handle, runtimes.UserInputEvent(s.waiting.inputID, s.waiting.sender, s.waiting.text))
		s.control(&pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED, RunState: pb.RunState_RUN_STATE_RUNNING})
		s.reply(nil)
		s.rpc("session/wait", map[string]string{"sessionId": s.handle})
	case "session/wait":
		s.state, s.failure = pb.RunState_RUN_STATE_SUCCEEDED, nil
		if s.reason != "completed" {
			s.state = pb.RunState_RUN_STATE_FAILED
			s.failure = &pb.FailureDetail{Code: pb.FailureCode_FAILURE_CODE_INTERNAL, Message: "DSH turn did not complete"}
		}
		s.control(&pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, RunState: s.state, Failure: proto.CloneOf(s.failure)})
		s.turn = ""
	}
}

func (s *session) fail(message string) {
	s.reply(errors.New(message))
	s.failure = &pb.FailureDetail{Code: pb.FailureCode_FAILURE_CODE_PROCESS_CRASHED, Message: message}
	s.state = pb.RunState_RUN_STATE_FAILED
	s.shutdown(true)
}
