package acp

import (
	"context"
	"errors"
	"sync"

	"agentd.dev/agentd/internal/runtimes"
	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	acpsdk "github.com/coder/acp-go-sdk"
	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
)

var errSessionClosed = errors.New("ACP session is closed")

type promptTurn struct {
	turnID string
	promptInput
	sent         chan struct{}
	done         chan struct{}
	interactions chan struct{}
}

type acpSession struct {
	conn             sessionConn
	streamID         string
	hostQuestions    bool
	openCodeChildren bool
	approvalMode     string
	lockedTools      spi.LockedMCPToolPolicy
	imageSupported   bool
	records          *recordStream
	cancel           context.CancelFunc
	stopping         chan struct{}
	finished         chan struct{}
	wake             chan struct{}

	mu                  sync.Mutex
	approvalBridges     []spi.WarmMCPBridge
	steeringMissing     bool
	instructions        string
	nativeID            acpsdk.SessionId
	setup               sessionSetup
	dshModelSwitch      bool
	preview             assistantPreview
	modelConfigInvalid  bool
	caps                *agentdv1.RuntimeCapabilities
	closing             bool
	force               bool
	cleanup             agentdv1.CleanupState
	runState            agentdv1.RunState
	failure             *agentdv1.FailureDetail
	active              *promptTurn
	transition          bool
	action              chan struct{}
	queue               []promptInput
	interactions        map[string]*pendingInteraction
	children            map[acpsdk.SessionId]childSession
	tools               map[toolKey]toolState
	notificationEnd     <-chan struct{}
	prompted            bool
	parked              bool
	diagnostics         runtimes.DiagnosticScrubber
	stderr              *runtimes.StderrTail
	modelID, providerID string
	usage               *agentdv1.UsageMetrics

	lifecycle sync.WaitGroup
	process   sync.WaitGroup
}

func (s *acpSession) StreamID() string { return s.streamID }
func (s *acpSession) NativeSessionHandle() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return string(s.nativeID)
}
func (s *acpSession) EffectiveCapabilities() *agentdv1.RuntimeCapabilities {
	s.mu.Lock()
	defer s.mu.Unlock()
	return proto.CloneOf(s.caps)
}
func (s *acpSession) Events() <-chan *agentdv1.RecordEnvelope {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.records.events()
}

func (s *acpSession) controlLocked(event *agentdv1.ControlEvent) {
	rec := &agentdv1.RecordEnvelope{Payload: &agentdv1.RecordEnvelope_ControlEvent{ControlEvent: event}}
	if s.active != nil && (event.Kind == agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED || event.Kind == agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED) {
		rec.TurnId = s.active.turnID
	}
	s.recordLocked(rec)
}

func (s *acpSession) recordLocked(env *agentdv1.RecordEnvelope) {
	if env.NativeSessionId == "" {
		env.NativeSessionId = string(s.nativeID)
	}
	s.records.append(env)
}

func (s *acpSession) capabilitiesUpdatedLocked() {
	s.controlLocked(&agentdv1.ControlEvent{
		Kind:         agentdv1.ControlEventKind_CONTROL_EVENT_KIND_CAPABILITIES_UPDATED,
		Capabilities: proto.CloneOf(s.caps),
	})
}

func (s *acpSession) enqueueLocked(input promptInput) {
	s.queue = append(s.queue, input)
	s.startNextLocked()
}

func (s *acpSession) startNextLocked() {
	if s.closing || s.transition || s.modelConfigInvalid || s.active != nil || len(s.queue) == 0 {
		return
	}
	input := s.queue[0]
	s.queue[0] = promptInput{}
	s.queue = s.queue[1:]
	s.startLocked(input)
}

func (s *acpSession) startLocked(input promptInput) {
	// IDs may be reused on a new turn. Retain in-flight background calls.
	for k, tool := range s.tools {
		if tool.ended || k.session == s.nativeID {
			delete(s.tools, k)
		}
	}
	if s.prompted {
		s.stderr.Reset()
	}
	s.prompted = true
	s.active = &promptTurn{
		turnID:       uuid.NewString(),
		promptInput:  input,
		sent:         make(chan struct{}),
		done:         make(chan struct{}),
		interactions: make(chan struct{}),
	}
	s.wake <- struct{}{}
}

func (s *acpSession) runPrompts(ctx context.Context) {
	defer s.lifecycle.Done()
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.wake:
			s.mu.Lock()
			if s.closing {
				s.mu.Unlock()
				return
			}
			turn, nativeID := s.active, s.nativeID
			s.userInputLocked(turn.promptInput)
			if s.instructions != "" {
				turn.blocks = append([]acpsdk.ContentBlock{acpsdk.TextBlock(s.instructions)}, turn.blocks...)
				s.instructions = ""
			}
			s.controlLocked(&agentdv1.ControlEvent{
				Kind:    agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED,
				InputId: turn.id,
				Sender:  turn.sender,
			})
			s.mu.Unlock()
			s.runPrompt(ctx, nativeID, turn)
		}
	}
}

func (s *acpSession) userInputLocked(input promptInput) {
	s.recordLocked(&agentdv1.RecordEnvelope{
		Payload: &agentdv1.RecordEnvelope_SemanticEvent{SemanticEvent: runtimes.UserInputEvent(input.id, input.sender, input.text)},
	})
}

func (s *acpSession) runPrompt(ctx context.Context, nativeID acpsdk.SessionId, turn *promptTurn) {
	resp, err := s.conn.Prompt(ctx, acpsdk.PromptRequest{
		SessionId: nativeID,
		Prompt:    turn.blocks,
	})
	s.mu.Lock()
	defer s.mu.Unlock()
	s.runState, s.failure = agentdv1.RunState_RUN_STATE_SUCCEEDED, nil
	switch {
	case ctx.Err() != nil || resp.StopReason == acpsdk.StopReasonCancelled || rpcErrorCode(err, -32800):
		s.runState = agentdv1.RunState_RUN_STATE_CANCELLED
		s.failure = &agentdv1.FailureDetail{Code: agentdv1.FailureCode_FAILURE_CODE_CANCELLED, Message: "ACP prompt cancelled"}
	case err != nil:
		s.runState = agentdv1.RunState_RUN_STATE_FAILED
		s.failure = s.promptFailure(err)
	}
	if resp.Usage != nil {
		s.reportPromptUsageLocked(resp.Usage)
	}
	s.controlLocked(&agentdv1.ControlEvent{
		Kind:     agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED,
		InputId:  turn.id,
		RunState: s.runState,
		Failure:  proto.CloneOf(s.failure),
		Message:  string(resp.StopReason),
	})
	s.preview.clear()
	turn.cancelInteractions()
	s.active = nil
	close(turn.done)
	s.startNextLocked()
}

func (t *promptTurn) cancelInteractions() {
	if !disconnected(t.interactions) {
		close(t.interactions)
	}
}

func disconnected(done <-chan struct{}) bool {
	select {
	case <-done:
		return true
	default:
		return false
	}
}

func (s *acpSession) promptFailure(err error) *agentdv1.FailureDetail {
	fallback := agentdv1.FailureCode_FAILURE_CODE_INTERNAL
	var requestErr *acpsdk.RequestError
	if errors.As(err, &requestErr) {
		input := spi.UpstreamFailureInput{Message: requestErr.Message, FallbackCode: fallback}
		switch {
		case requestErr.Code == -32000: // ACP Authentication required
			input.ErrorType = "authentication_error"
		case requestErr.Code >= 400 && requestErr.Code <= 599:
			input.HTTPStatus = requestErr.Code
		}
		if failure := runtimes.UpstreamFailure(input, requestErr.Data); runtimes.UpstreamObserved(failure) {
			return s.diagnostics.Failure(failure)
		}
	}
	if failure := s.stderr.Failure(fallback); failure != nil {
		return s.diagnostics.Failure(failure)
	}
	return &agentdv1.FailureDetail{Code: fallback, Message: s.diagnostics.Text(safeRPCError(err).Error())}
}
