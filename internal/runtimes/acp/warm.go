package acp

import (
	"context"
	"strings"

	"agentd.dev/agentd/internal/runtimes"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
)

func (*Driver) SupportsWarmReuse() bool { return true }

func (s *acpSession) ParkForReuse() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing || s.modelConfigInvalid || disconnected(s.conn.Done()) || s.active != nil || s.transition || len(s.queue) != 0 ||
		len(s.interactions) != 0 || s.runState != pb.RunState_RUN_STATE_SUCCEEDED || s.nativeID == "" {
		return false
	}
	s.parked = true
	s.records.finish()
	return true
}

func (s *acpSession) ResumeWarm(ctx context.Context, req spi.OpenRequest) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	spec := req.Spec
	hasInput := strings.TrimSpace(spec.GetPrompt()) != "" || len(spec.GetInputParts()) != 0
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.parked || s.closing || disconnected(s.conn.Done()) {
		return spi.ErrWarmUnavailable
	}
	var input promptInput
	if hasInput {
		var err error
		input, err = newPromptInput(spec.GetInputId(), spec.GetSender(), spec.GetPrompt(), spec.GetInputParts(), s.imageSupported)
		if err != nil {
			return unsupportedSelection(err.Error())
		}
	}
	s.records = newRecordStream(uuid.NewString())
	s.parked = false
	s.diagnostics = runtimes.NewDiagnosticScrubber(spec)
	s.failure, s.usage = nil, nil
	clear(s.children)
	clear(s.tools)
	s.controlLocked(&pb.ControlEvent{
		Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_SESSION_OPENED, RunState: pb.RunState_RUN_STATE_RUNNING, Capabilities: proto.CloneOf(s.caps),
	})
	if hasInput {
		s.enqueueLocked(input)
	}
	return nil
}
