package codex

import (
	"context"
	"strings"

	"agentd.dev/agentd/internal/runtimes"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func (*Driver) SupportsWarmReuse() bool { return true }

func (s *session) ParkForReuse() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped() || s.eventsClosed || s.busyLocked() || len(s.queue) != 0 || len(s.interactions) != 0 ||
		s.lastState != pb.RunState_RUN_STATE_SUCCEEDED || s.nativeID == "" {
		return false
	}
	s.parked = true
	close(s.events)
	return true
}

func (s *session) ResumeWarm(ctx context.Context, req spi.OpenRequest) error {
	spec := req.Spec
	hasInput := spec.GetPrompt() != "" || len(spec.GetInputParts()) != 0
	var initial delivery
	if hasInput {
		var err error
		initial, err = newDelivery("", spec.GetInputId(), spec.GetSender(), spec.GetPrompt(), spec.GetInputParts())
		if err != nil {
			return &spi.StartupError{Code: pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, Message: err.Error()}
		}
	}
	s.mu.Lock()
	if !s.parked || s.stopped() || s.eventsClosed {
		s.mu.Unlock()
		return spi.ErrWarmUnavailable
	}
	s.events = make(chan *pb.RecordEnvelope, eventBuffer+terminalSlots)
	s.parked, s.resumedWarm = false, true
	s.previousWarmTurnID = s.lastTurnID
	s.runID, s.seq = spec.GetRunId(), 0
	s.diagnostics = runtimes.NewDiagnosticScrubber(spec)
	s.lastFailure = nil
	clear(s.turnFailures)
	s.emitLocked(recordLocation{}, &pb.ControlEvent{
		Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_SESSION_OPENED, RunState: pb.RunState_RUN_STATE_RUNNING, Capabilities: s.EffectiveCapabilities(),
	})
	if s.approvalMode == "auto_safe" {
		s.autoSafeWarningLocked()
	}
	if !hasInput {
		s.mu.Unlock()
		return nil
	}
	turn := s.reserveLocked()
	s.mu.Unlock()
	_, err := s.startTurn(ctx, turn, initial)
	return err
}

func (s *session) autoSafeWarningLocked() {
	s.emitLocked(recordLocation{}, &pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_WARNING,
		Message: "Codex uses host approval for auto_safe: app-server does not expose a distinct MCP tool authorization callback"})
}

func (s *session) ignoreParkedFrameLocked(msg rpcMessage, notice notification, request bool) bool {
	if s.parked {
		return msg.Method != "" && msg.Method != "thread/closed"
	}
	if !s.resumedWarm || msg.Method == "" {
		return false
	}
	// A completed turn's late notifications can share the same native thread
	// as the next run. Retain the last completed turn ID across WAL rotation.
	turnID := notice.TurnID
	if turnID == "" {
		turnID = notice.Turn.ID
	}
	if turnID != "" && turnID == s.previousWarmTurnID {
		return true
	}
	if request {
		return s.active == nil && s.starting == nil
	}
	if turnID != "" && notice.ThreadID == s.nativeID {
		if s.active == nil {
			return turnID != s.lastTurnID
		}
		if s.active.id != "" && turnID != s.active.id {
			return true
		}
	}
	if s.active == nil && s.starting == nil {
		return strings.HasPrefix(msg.Method, "item/") || strings.HasPrefix(msg.Method, "turn/")
	}
	return false
}
