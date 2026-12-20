package codex

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"

	"agentd.dev/agentd/internal/runtimes"
	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var (
	_ spi.RuntimeSession    = (*session)(nil)
	_ spi.ModelInputSession = (*session)(nil)
)

const (
	eventBuffer   = 512
	terminalSlots = 2
	maxQueue      = 128
)

type session struct {
	streamID, sessionID, runID string
	diagnostics                runtimes.DiagnosticScrubber
	host                       spi.HostRuntime
	hostQuestions              bool
	approvalMode               string
	lockedMCP                  map[string]string // verified server name -> registration environment

	events                           chan *agentdv1.RecordEnvelope
	writes                           chan writeRequest
	wake                             chan struct{}
	stop, readDone, exited, finished chan struct{}
	stopOnce                         sync.Once
	workers, lifecycle               sync.WaitGroup
	reason                           stopReason
	waitErr                          error
	cleanup                          agentdv1.CleanupState

	mu                         sync.Mutex
	serviceTier                string
	effort, modelID, turnModel string
	providerID, customProvider string
	outputSchema               json.RawMessage
	modelExplicit              bool
	managed                    bool
	nativeID                   string
	seq                        uint64
	nextID                     int64
	privateReplies             map[int64]struct{}
	calls                      map[int64]rpcCall
	children                   map[string]childLink
	interactions               map[string]*interaction
	hostIDs                    runtimes.InteractionIDs
	active, starting           *turnState
	interrupting               bool
	queue                      []delivery
	lastState                  agentdv1.RunState
	lastFailure                *agentdv1.FailureDetail
	lastTurnID                 string
	turnFailures               map[turnKey]*agentdv1.FailureDetail
	eventsClosed               bool
	parked, resumedWarm        bool
	previousWarmTurnID         string
}

func newSession(req spi.OpenRequest) *session {
	var schema json.RawMessage
	if raw := strings.TrimSpace(req.Spec.GetOutputSchemaJson()); raw != "" && json.Valid([]byte(raw)) {
		var compact bytes.Buffer
		if json.Compact(&compact, []byte(raw)) == nil {
			schema = compact.Bytes()
		}
	}
	return &session{
		streamID: uuid.NewString(), sessionID: req.Spec.GetSessionId(), runID: req.Spec.GetRunId(),
		serviceTier: req.Spec.GetServiceTier(), effort: req.Spec.GetReasoningEffort(), host: req.Host,
		modelID: req.Spec.GetModel(), providerID: req.Spec.GetModelProvider().GetProviderId(),
		outputSchema:  schema,
		diagnostics:   runtimes.NewDiagnosticScrubber(req.Spec),
		hostQuestions: spi.EffectiveUserQuestionsMode(req.Spec) == "host", approvalMode: req.Spec.GetApprovalMode(),
		events: make(chan *agentdv1.RecordEnvelope, eventBuffer+terminalSlots),
		writes: make(chan writeRequest), wake: make(chan struct{}, 1),
		stop: make(chan struct{}), readDone: make(chan struct{}),
		exited: make(chan struct{}), finished: make(chan struct{}),
		calls: make(map[int64]rpcCall), privateReplies: make(map[int64]struct{}), children: make(map[string]childLink),
		interactions: make(map[string]*interaction), turnFailures: make(map[turnKey]*agentdv1.FailureDetail),
	}
}

func (s *session) StreamID() string { return s.streamID }

func (s *session) NativeSessionHandle() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.managed && s.nativeID != "" {
		return managedHandlePrefix + s.nativeID
	}
	return s.nativeID
}

func (s *session) threadID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.nativeID
}

func (s *session) EffectiveCapabilities() *agentdv1.RuntimeCapabilities {
	caps := defaultCapabilities()
	caps.SupportsUserQuestions = s.hostQuestions
	return caps
}

func (s *session) Events() <-chan *agentdv1.RecordEnvelope {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.events
}

type recordLocation struct {
	threadID, turnID, spanID string
	path                     []string
	pathReported             bool
}

func (s *session) emitLocked(location recordLocation, payload proto.Message) {
	if s.eventsClosed || s.parked {
		return
	}
	if len(s.events) >= eventBuffer {
		s.requestStop(stopReason{failure: &agentdv1.FailureDetail{
			Code: agentdv1.FailureCode_FAILURE_CODE_INTERNAL, Message: "codex event consumer fell behind",
		}})
		return
	}
	s.appendLocked(location, payload)
}

func (s *session) appendLocked(location recordLocation, payload proto.Message) {
	if location.threadID == "" {
		location.threadID = s.nativeID
	}
	s.seq++
	record := &agentdv1.RecordEnvelope{
		StreamId: s.streamID, SessionId: s.sessionID, RunId: s.runID, Seq: s.seq,
		NativeSessionId: location.threadID, TurnId: location.turnID, SpanId: location.spanID,
		AgentPath: append([]string(nil), location.path...), ObservedAt: timestamppb.Now(),
	}
	switch event := payload.(type) {
	case *agentdv1.ControlEvent:
		// The kernel redacts received records in place.
		record.Payload = &agentdv1.RecordEnvelope_ControlEvent{ControlEvent: proto.CloneOf(event)}
	case *agentdv1.SemanticEvent:
		semantic := proto.CloneOf(event)
		if semantic.GetTurnModel().GetModel() == "" && len(location.path) > 0 {
			semantic.TurnModel = childTurnModel(s.children[location.threadID].model)
		}
		record.Payload = &agentdv1.RecordEnvelope_SemanticEvent{SemanticEvent: semantic}
	case *agentdv1.NativeFrame:
		record.Payload = &agentdv1.RecordEnvelope_NativeFrame{NativeFrame: event}
	}
	s.events <- record
}

func (s *session) finish(failure *agentdv1.FailureDetail) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.parked {
		s.eventsClosed = true
		return
	}
	state, turnID := s.lastState, s.lastTurnID
	switch {
	case failure != nil:
		state = agentdv1.RunState_RUN_STATE_FAILED
		if failure.GetCode() == agentdv1.FailureCode_FAILURE_CODE_PROCESS_CRASHED && !runtimes.UpstreamObserved(failure) {
			if s.active != nil {
				turnID = s.active.id
			}
			if turnFailure := s.turnFailures[turnKey{s.nativeID, turnID}]; runtimes.UpstreamObserved(turnFailure) {
				failure = turnFailure
			} else if runtimes.UpstreamObserved(s.lastFailure) {
				failure = s.lastFailure
			}
		}
	case s.active != nil:
		state, turnID = agentdv1.RunState_RUN_STATE_CANCELLED, s.active.id
		failure = &agentdv1.FailureDetail{Code: agentdv1.FailureCode_FAILURE_CODE_CANCELLED, Message: "codex session closed during a turn"}
	case state == agentdv1.RunState_RUN_STATE_UNSPECIFIED:
		state = agentdv1.RunState_RUN_STATE_SUCCEEDED
	default:
		failure = s.lastFailure
	}
	s.queue = nil
	clear(s.calls)
	clear(s.interactions)
	s.appendLocked(recordLocation{turnID: turnID}, &agentdv1.ControlEvent{
		Kind: agentdv1.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL, RunState: state,
		Failure: failure, CleanupState: s.cleanup,
	})
	s.appendLocked(recordLocation{}, &agentdv1.ControlEvent{
		Kind: agentdv1.ControlEventKind_CONTROL_EVENT_KIND_SESSION_CLOSED, CleanupState: s.cleanup,
	})
	s.eventsClosed = true
	close(s.events)
}

func (s *session) stopped() bool {
	select {
	case <-s.stop:
		return true
	default:
		return false
	}
}

func (s *session) busyLocked() bool {
	return s.active != nil || s.starting != nil || s.interrupting
}

func (s *session) wakeQueueLocked() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

func (s *session) dispatchQueue() {
	for {
		select {
		case <-s.stop:
			return
		case <-s.wake:
		}
		s.mu.Lock()
		if s.stopped() || s.busyLocked() || len(s.queue) == 0 {
			s.mu.Unlock()
			continue
		}
		input := s.queue[0]
		s.queue[0] = delivery{}
		s.queue = s.queue[1:]
		turn := s.reserveLocked()
		s.mu.Unlock()

		turnID, err := s.startTurn(context.Background(), turn, input, nil)
		status := agentdv1.DeliveryStatus_DELIVERY_STATUS_STARTED
		if err != nil {
			status = agentdv1.DeliveryStatus_DELIVERY_STATUS_FAILED
		}
		s.ack(input, turnID, status, err)
	}
}

func (s *session) Withdraw(ctx context.Context, inputID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if inputID == "" {
		return errors.New("codex withdraw requires an input ID")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, input := range s.queue {
		if input.inputID == inputID {
			copy(s.queue[i:], s.queue[i+1:])
			s.queue[len(s.queue)-1] = delivery{}
			s.queue = s.queue[:len(s.queue)-1]
			return nil
		}
	}
	return fmt.Errorf("codex input %q is not queued", inputID)
}
