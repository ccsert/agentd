package claude

import (
	"context"

	"agentd.dev/agentd/internal/runtimes"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func (*Driver) SupportsWarmReuse() bool { return true }

func (s *session) ParkForReuse() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.mcpPolicy != nil || s.isStopping() || s.active != nil || s.replacement != nil || len(s.queue) != 0 ||
		len(s.interactions) != 0 || s.lastState != pb.RunState_RUN_STATE_SUCCEEDED || s.nativeID == "" {
		return false
	}
	s.parked = true
	close(s.events)
	return true
}

func (s *session) ResumeWarm(ctx context.Context, req spi.OpenRequest) error {
	spec := req.Spec
	policy, err := newMCPPolicy(spec)
	if err != nil || policy != nil {
		return spi.ErrWarmUnavailable
	}
	hasInput := spec.GetPrompt() != "" || len(spec.GetInputParts()) != 0
	var initial input
	if hasInput {
		var err error
		initial, err = newInput("", spec.GetInputId(), spec.GetSender(), spec.GetPrompt(), spec.GetInputParts())
		if err != nil {
			return &spi.StartupError{Code: pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, Message: err.Error()}
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.parked || s.isStopping() {
		return spi.ErrWarmUnavailable
	}
	s.eventsMu.Lock()
	s.events = make(chan *pb.RecordEnvelope, 256)
	s.eventsMu.Unlock()
	s.parked = false
	s.runID, s.seq = spec.GetRunId(), 0
	s.diagnostics = runtimes.NewDiagnosticScrubber(spec)
	s.control("", &pb.ControlEvent{
		Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_SESSION_OPENED, RunState: pb.RunState_RUN_STATE_RUNNING, Capabilities: s.EffectiveCapabilities(),
	})
	if hasInput {
		return s.startTurn(ctx, initial)
	}
	return nil
}
