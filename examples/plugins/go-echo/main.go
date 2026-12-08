// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"os"
	"strings"
	"sync"

	"agentd.dev/agentd/examples/plugins/internal/driverkit"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	runtimeID             = "echo"
	defaultGreetingPrefix = "echo:"
)

type echoServer struct {
	agentdv1.UnimplementedDriverPluginServiceServer
	sessions sync.Map // plugin session ID -> *echoSession
}

// Session operations serialize state changes and their corresponding records.
type echoSession struct {
	mu           sync.Mutex
	log          *driverkit.Records
	runID        string
	workdir      string
	nativeHandle string
	updatedAt    *timestamppb.Timestamp
	questions    bool
	turn         string
	question     string
	pending      []*agentdv1.DeliverPluginInputRequest
	closed       bool
}

func main() { driverkit.Serve(&echoServer{}) }

func capabilities(questions bool) *agentdv1.RuntimeCapabilities {
	return &agentdv1.RuntimeCapabilities{
		SupportsSteer: questions, SupportsWithdraw: questions, SupportsUserQuestions: questions,
		SupportsCompact: true, SupportsFork: true, SupportsSessionList: true,
		AttributionTier: agentdv1.AttributionTier_ATTRIBUTION_TIER_NONE,
	}
}

func (s *echoServer) GetPluginManifest(context.Context, *agentdv1.GetPluginManifestRequest) (*agentdv1.GetPluginManifestResponse, error) {
	manifest := driverkit.Manifest(runtimeID)
	manifest.SupportsCompact = true
	manifest.SupportsSessionList = true
	manifest.OptionSchemas = []*agentdv1.PluginOptionSchema{
		{Key: "greeting_prefix", Type: agentdv1.PluginOptionType_PLUGIN_OPTION_TYPE_STRING, DefaultValue: defaultGreetingPrefix},
		{Key: "api_secret", Type: agentdv1.PluginOptionType_PLUGIN_OPTION_TYPE_STRING, Secret: true, Description: "Optional upstream API secret"},
	}
	return manifest, nil
}

func (s *echoServer) ProbePluginRuntime(_ context.Context, req *agentdv1.ProbePluginRuntimeRequest) (*agentdv1.ProbePluginRuntimeResponse, error) {
	if req.GetRuntimeId() != runtimeID {
		return nil, status.Error(codes.NotFound, "unknown echo runtime")
	}
	return &agentdv1.ProbePluginRuntimeResponse{Runtime: &agentdv1.RuntimeDescriptor{
		RuntimeId: runtimeID, DisplayName: "Go Echo", Source: "plugin",
		ProtocolFamily: agentdv1.ProtocolFamily_PROTOCOL_FAMILY_PLUGIN, Installed: true,
		Version: driverkit.Version, Capabilities: capabilities(true),
	}}, nil
}

func (s *echoServer) OpenPluginSession(_ context.Context, req *agentdv1.OpenPluginSessionRequest) (*agentdv1.OpenPluginSessionResponse, error) {
	spec := req.GetSpec()
	if spec.GetRuntimeId() != runtimeID {
		return nil, status.Error(codes.InvalidArgument, "an echo run spec is required")
	}
	if spec.GetForkSession() && strings.TrimSpace(spec.GetNativeSessionHandle()) == "" {
		return nil, status.Error(codes.InvalidArgument, "fork requires a native session handle")
	}
	if (!spec.GetForkSession() && spec.GetNativeSessionHandle() != "") || len(spec.GetMcpServers()) > 0 {
		return nil, status.Error(codes.FailedPrecondition, "echo does not support resume or MCP")
	}
	session := &echoSession{
		log: driverkit.NewRecords(spec), runID: spec.GetRunId(), questions: spec.GetUserQuestionsMode() == "host",
	}
	session.workdir = req.GetResolvedWorkdir()
	session.nativeHandle = session.log.ID
	for session.nativeHandle == spec.GetNativeSessionHandle() {
		session.nativeHandle = uuid.NewString()
	}
	session.updatedAt = timestamppb.Now()
	session.log.Control("", &agentdv1.ControlEvent{
		Kind: agentdv1.ControlEventKind_CONTROL_EVENT_KIND_SESSION_OPENED, Message: req.GetResolvedWorkdir(),
	})
	if spec.GetPrompt() != "" {
		session.startTurn(&agentdv1.DeliverInputCommand{InputId: spec.GetInputId(), Content: spec.GetPrompt()}, spec.GetSender())
	}
	s.sessions.Store(session.log.ID, session)
	response := session.log.OpenResponse(capabilities(session.questions))
	response.NativeSessionHandle = session.nativeHandle
	return response, nil
}

func (s *echoServer) session(id string) (*echoSession, error) {
	value, ok := s.sessions.Load(id)
	if !ok {
		return nil, status.Error(codes.NotFound, "unknown echo session")
	}
	return value.(*echoSession), nil
}

func (s *echoServer) DeliverPluginInput(_ context.Context, req *agentdv1.DeliverPluginInputRequest) (*agentdv1.DeliverPluginInputResponse, error) {
	session, err := s.session(req.GetPluginSessionId())
	if err != nil {
		return nil, err
	}
	input := req.GetInput()
	if input == nil || input.GetInputId() == "" {
		return nil, status.Error(codes.InvalidArgument, "input and input ID are required")
	}
	session.mu.Lock()
	defer session.mu.Unlock()
	if session.closed {
		return nil, status.Error(codes.FailedPrecondition, "echo session ended")
	}

	result := &agentdv1.CommandResult{CommandId: req.GetCommandId(), RunId: session.runID, ProcessedAt: timestamppb.Now(), Accepted: true}
	switch input.GetMode() {
	case agentdv1.DeliveryMode_DELIVERY_MODE_NOW:
		if session.turn == "" {
			result.Accepted, result.DeliveryStatus = false, agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_NO_ACTIVE_TURN
		} else {
			result.DeliveryStatus = agentdv1.DeliveryStatus_DELIVERY_STATUS_INJECTED
			session.echo(input.GetContent(), req.GetSender())
		}
	case agentdv1.DeliveryMode_DELIVERY_MODE_AFTER_TURN, agentdv1.DeliveryMode_DELIVERY_MODE_WHEN_IDLE:
		switch {
		case session.turn == "":
			result.DeliveryStatus = agentdv1.DeliveryStatus_DELIVERY_STATUS_STARTED
			session.startTurn(input, req.GetSender())
		case input.GetMode() == agentdv1.DeliveryMode_DELIVERY_MODE_AFTER_TURN:
			result.DeliveryStatus = agentdv1.DeliveryStatus_DELIVERY_STATUS_QUEUED_NATIVE
			session.pending = append(session.pending, req)
		default:
			result.Accepted, result.DeliveryStatus = false, agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_BUSY
		}
	default:
		result.Accepted, result.DeliveryStatus = false, agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED
		result.Failure = unsupported("echo supports NOW, AFTER_TURN and WHEN_IDLE")
	}
	return &agentdv1.DeliverPluginInputResponse{Result: result}, nil
}

func (s *echoServer) AbortPluginSession(_ context.Context, req *agentdv1.AbortPluginSessionRequest) (*agentdv1.AbortPluginSessionResponse, error) {
	session, err := s.session(req.GetPluginSessionId())
	if err != nil {
		return nil, err
	}
	session.mu.Lock()
	defer session.mu.Unlock()
	if session.turn == "" {
		return &agentdv1.AbortPluginSessionResponse{Failure: unsupported("no active echo turn")}, nil
	}
	session.endTurn(agentdv1.RunState_RUN_STATE_CANCELLED, req.GetReason())
	session.startPending()
	return &agentdv1.AbortPluginSessionResponse{Accepted: true}, nil
}

func (s *echoServer) WithdrawPluginInput(_ context.Context, req *agentdv1.WithdrawPluginInputRequest) (*agentdv1.WithdrawPluginInputResponse, error) {
	session, err := s.session(req.GetPluginSessionId())
	if err != nil {
		return nil, err
	}
	session.mu.Lock()
	defer session.mu.Unlock()
	for i, pending := range session.pending {
		if pending.GetInput().GetInputId() == req.GetInputId() {
			copy(session.pending[i:], session.pending[i+1:])
			session.pending[len(session.pending)-1] = nil
			session.pending = session.pending[:len(session.pending)-1]
			return &agentdv1.WithdrawPluginInputResponse{Accepted: true}, nil
		}
	}
	return &agentdv1.WithdrawPluginInputResponse{Failure: unsupported("input is not queued")}, nil
}

func (s *echoServer) AnswerPluginInteraction(_ context.Context, req *agentdv1.AnswerPluginInteractionRequest) (*agentdv1.AnswerPluginInteractionResponse, error) {
	session, err := s.session(req.GetPluginSessionId())
	if err != nil {
		return nil, err
	}
	session.mu.Lock()
	defer session.mu.Unlock()
	answer := req.GetAnswer()
	if session.question == "" || session.question != answer.GetRequestId() {
		return &agentdv1.AnswerPluginInteractionResponse{Failure: unsupported("unknown echo question")}, nil
	}
	session.log.Control(session.turn, &agentdv1.ControlEvent{
		Kind:        agentdv1.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_RESOLVED,
		Interaction: &agentdv1.InteractionRequest{RequestId: session.question},
	})
	session.echo(answer.GetAnswerText(), nil)
	session.endTurn(agentdv1.RunState_RUN_STATE_SUCCEEDED, "")
	session.startPending()
	return &agentdv1.AnswerPluginInteractionResponse{Accepted: true}, nil
}

func (s *echoServer) StreamPluginRecords(req *agentdv1.StreamPluginRecordsRequest, stream agentdv1.DriverPluginService_StreamPluginRecordsServer) error {
	session, err := s.session(req.GetPluginSessionId())
	if err != nil {
		return err
	}
	return session.log.Stream(req.GetAfterSeq(), stream)
}

func (s *echoServer) ClosePluginSession(_ context.Context, req *agentdv1.ClosePluginSessionRequest) (*agentdv1.ClosePluginSessionResponse, error) {
	if value, ok := s.sessions.LoadAndDelete(req.GetPluginSessionId()); ok {
		session := value.(*echoSession)
		session.mu.Lock()
		if !session.closed {
			state := agentdv1.RunState_RUN_STATE_SUCCEEDED
			if session.turn != "" || req.GetForce() {
				state = agentdv1.RunState_RUN_STATE_CANCELLED
			}
			session.finish(state)
		}
		session.mu.Unlock()
	}
	return &agentdv1.ClosePluginSessionResponse{CleanupState: agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED}, nil
}

func (s *echoSession) startTurn(input *agentdv1.DeliverInputCommand, sender *agentdv1.ActorRef) {
	s.turn = uuid.NewString()
	s.log.Control(s.turn, &agentdv1.ControlEvent{
		Kind: agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED, InputId: input.GetInputId(), Sender: sender,
	})
	switch input.GetContent() {
	case "/finish":
		s.endTurn(agentdv1.RunState_RUN_STATE_SUCCEEDED, "")
		s.finish(agentdv1.RunState_RUN_STATE_SUCCEEDED)
		return
	case "/ask":
		if s.questions {
			s.question = uuid.NewString()
			s.log.Control(s.turn, &agentdv1.ControlEvent{
				Kind: agentdv1.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED,
				Interaction: &agentdv1.InteractionRequest{
					RequestId: s.question, Kind: "question", Prompt: "What should I echo?", AllowFreeText: true,
				},
			})
			return
		}
	}
	s.echo(input.GetContent(), sender)
	s.endTurn(agentdv1.RunState_RUN_STATE_SUCCEEDED, "")
}

func (s *echoSession) echo(text string, sender *agentdv1.ActorRef) {
	prefix, configured := os.LookupEnv("AGENTD_PLUGIN_OPT_GREETING_PREFIX")
	if !configured {
		prefix = defaultGreetingPrefix
	}
	s.log.Append(&agentdv1.RecordEnvelope{
		TurnId: s.turn,
		Payload: &agentdv1.RecordEnvelope_SemanticEvent{SemanticEvent: &agentdv1.SemanticEvent{
			Kind: agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA, Text: prefix + text, Sender: sender,
		}},
	})
}

func (s *echoSession) startPending() {
	for len(s.pending) > 0 && s.turn == "" && !s.closed {
		req := s.pending[0]
		s.pending[0] = nil
		s.pending = s.pending[1:]
		s.startTurn(req.GetInput(), req.GetSender())
	}
}

func (s *echoSession) endTurn(state agentdv1.RunState, reason string) {
	s.log.Control(s.turn, &agentdv1.ControlEvent{Kind: agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, RunState: state, Message: reason})
	s.turn, s.question = "", ""
}

func (s *echoSession) finish(state agentdv1.RunState) {
	s.closed, s.pending = true, nil
	s.log.Control(s.turn, &agentdv1.ControlEvent{
		Kind: agentdv1.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL, RunState: state,
		CleanupState: agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED,
	})
}

func unsupported(message string) *agentdv1.FailureDetail {
	return &agentdv1.FailureDetail{Code: agentdv1.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, Message: message}
}
