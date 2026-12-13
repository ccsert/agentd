package pi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const maxPendingDialogs = 128

type pendingInteraction struct {
	wireID, method string
	options        []string
	deadline       time.Time
	done           chan struct{}
}

func (s *session) awaitManaged(ctx context.Context) error {
	if s.policy.Token == "" {
		return nil
	}
	select {
	case <-s.ready:
		return nil
	case <-s.stop:
	case <-ctx.Done():
	}
	return unsupported("Pi did not confirm the managed extension protocol before the first prompt")
}

func (s *session) receiveUI(event frame) {
	if event.Method == "setStatus" && event.StatusKey == managedProtocol && event.StatusText == s.policy.Token && s.policy.Token != "" {
		if !s.managedReady {
			s.managedReady = true
			close(s.ready)
		}
		return
	}
	if event.Method == "notify" && s.managedReady {
		var notice struct{ Policy, ToolCallID, Reason string }
		if json.Unmarshal([]byte(event.UIMessage), &notice) == nil && notice.Policy == s.policy.Token && notice.Reason != "" {
			s.interactionWarning(uuid.NewString(), notice.Reason)
		}
		return
	}
	if !slices.Contains([]string{"confirm", "input", "select", "editor"}, event.Method) || event.ID == "" {
		return
	}
	if _, exists := s.nativeDialogs[event.ID]; exists {
		return
	}
	if !s.managedReady || !s.busy || s.policy.Questions != "host" || len(s.pending) >= maxPendingDialogs {
		ctx, cancel := context.WithTimeout(context.Background(), rpcTimeout)
		defer cancel()
		if err := s.writeUI(ctx, request{Type: "extension_ui_response", ID: event.ID, Cancelled: true}); err == nil && s.managedReady {
			s.interactionWarning(uuid.NewString(), "Pi dialog denied by the managed interaction policy")
		}
		return
	}
	id := uuid.NewString()
	pending := &pendingInteraction{
		wireID: event.ID, method: event.Method, options: event.Options, done: make(chan struct{}),
	}
	s.pending[id], s.nativeDialogs[event.ID] = pending, id
	control := &pb.InteractionRequest{
		RequestId: id, Kind: "question", Prompt: event.Title,
		Options: slices.Clone(pending.options), AllowFreeText: event.Method != "select" && event.Method != "confirm",
	}
	if event.Method == "confirm" {
		control.Kind = "approval"
	}
	if event.UIMessage != "" {
		control.Prompt = strings.TrimSpace(event.Title + "\n" + event.UIMessage)
	}
	ttl := s.interactionTTL
	if event.UITimeout > 0 && event.UITimeout <= int64((1<<63-1)/time.Millisecond) {
		nativeTTL := time.Duration(event.UITimeout) * time.Millisecond
		if ttl == 0 || nativeTTL < ttl {
			ttl = nativeTTL
		}
	}
	if ttl > 0 {
		pending.deadline = time.Now().Add(ttl)
		control.ExpiresAt = timestamppb.New(pending.deadline)
	}
	s.emitControl(&pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED,
		Interaction: control, RunState: pb.RunState_RUN_STATE_WAITING_INTERACTION})
	// Two competing timers can race to send the same rejection and
	// lose the kernel command's identity. Standalone sessions still own
	// their timer, and AnswerInteraction always checks the native deadline.
	if !s.hostManagesDeadlines && !pending.deadline.IsZero() {
		s.workers.Go(func() { s.expireInteraction(id, pending) })
	}
}

// writeUI waits for the sole stdin writer to flush the response. Pi sends
// no RPC acknowledgement for this message. The caller holds s.mu so a
// subsequent Pi event cannot overtake the resolution record.
func (s *session) writeUI(ctx context.Context, reply request) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case <-s.stop:
		return io.ErrClosedPipe
	default:
	}
	reply.written = make(chan error, 1)
	select {
	case s.writes <- reply:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case err := <-reply.written:
		return err
	case <-ctx.Done():
		// The response may have reached Pi. Never retry an ambiguous write.
		s.stopLocked(true, &pb.FailureDetail{Code: pb.FailureCode_FAILURE_CODE_PROCESS_CRASHED,
			Message: "Pi stdin interaction response write timed out"})
		return ctx.Err()
	}
}

func (s *session) AnswerInteraction(ctx context.Context, cmd *pb.AnswerInteractionCommand) error {
	ctx, cancel := context.WithTimeout(ctx, rpcTimeout)
	defer cancel()
	s.mu.Lock()
	defer s.mu.Unlock()
	id := cmd.GetRequestId()
	pending := s.pending[id]
	if pending == nil {
		// The kernel watchdog can send the same denial as the driver deadline.
		if _, expired := s.expired[id]; expired && emptyDenial(cmd) {
			return nil
		}
		return errors.New("Pi interaction is no longer pending")
	}
	if !pending.deadline.IsZero() && !time.Now().Before(pending.deadline) {
		if !emptyDenial(cmd) {
			return errors.New("Pi interaction has expired")
		}
		return s.denyExpired(ctx, id, pending)
	}
	reply, reason, err := pending.answer(cmd)
	if err != nil {
		return err
	}
	if err := s.writeUI(ctx, reply); err != nil {
		return err
	}
	s.resolveInteraction(id, reason)
	return nil
}

func emptyDenial(cmd *pb.AnswerInteractionCommand) bool {
	return !cmd.GetApproved() && cmd.GetAnswerText() == "" && len(cmd.GetSelectedOptions()) == 0
}

func (p *pendingInteraction) answer(cmd *pb.AnswerInteractionCommand) (request, string, error) {
	reply := request{Type: "extension_ui_response", ID: p.wireID}
	if p.method == "confirm" {
		approved := cmd.GetApproved()
		reply.Confirmed = &approved
		if !approved {
			return reply, "Pi tool call denied by host", nil
		}
		return reply, "Pi tool call approved by host", nil
	}
	if emptyDenial(cmd) {
		reply.Cancelled = true
		return reply, "Pi question declined by host", nil
	}
	value := cmd.GetAnswerText()
	if p.method == "select" {
		options := cmd.GetSelectedOptions()
		if len(options) > 1 || (len(options) == 1 && value != "" && value != options[0]) {
			return reply, "", errors.New("Pi question expects a single selected option")
		}
		if len(options) == 1 {
			value = options[0]
		}
		if !slices.Contains(p.options, value) {
			return reply, "", errors.New("Pi question answer must match one of the options")
		}
	} else if len(cmd.GetSelectedOptions()) != 0 {
		return reply, "", errors.New("Pi question expects a text answer")
	}
	reply.Value = &value
	return reply, "Pi question answered by host", nil
}

func (s *session) expireInteraction(id string, pending *pendingInteraction) {
	timer := time.NewTimer(time.Until(pending.deadline))
	defer timer.Stop()
	select {
	case <-pending.done:
		return
	case <-s.stop:
		return
	case <-timer.C:
	}
	ctx, cancel := context.WithTimeout(context.Background(), rpcTimeout)
	defer cancel()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pending[id] == pending {
		_ = s.denyExpired(ctx, id, pending)
	}
}

func (s *session) denyExpired(ctx context.Context, id string, pending *pendingInteraction) error {
	reply := request{Type: "extension_ui_response", ID: pending.wireID, Cancelled: true}
	if err := s.writeUI(ctx, reply); err != nil {
		s.stopLocked(true, &pb.FailureDetail{Code: pb.FailureCode_FAILURE_CODE_INTERACTION_TIMEOUT,
			Message: "Pi could not deny the expired interaction", Details: map[string]string{"request_id": id}})
		return fmt.Errorf("deny expired Pi interaction: %w", err)
	}
	if s.expired == nil {
		s.expired = make(map[string]struct{})
	}
	if len(s.expired) >= maxPendingDialogs {
		clear(s.expired)
	}
	s.expired[id] = struct{}{}
	const reason = "Pi interaction timed out and was denied"
	s.emitControl(&pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_WARNING, Message: reason})
	s.resolveInteraction(id, reason)
	return nil
}

func (s *session) interactionWarning(id, reason string) {
	s.emitControl(&pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_WARNING, Message: reason})
	s.interactionResolved(id, reason)
}

func (s *session) interactionResolved(id, reason string) {
	s.emitControl(&pb.ControlEvent{Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_RESOLVED,
		Interaction: &pb.InteractionRequest{RequestId: id}, Message: reason})
}

func (s *session) resolveInteraction(id, reason string) {
	pending := s.pending[id]
	close(pending.done)
	// Remember seen wire IDs for this turn, even after a dialog was resolved.
	delete(s.pending, id)
	s.interactionResolved(id, reason)
}

func (s *session) finishInteractions(reason string) {
	for id := range s.pending {
		s.resolveInteraction(id, reason)
	}
	clear(s.nativeDialogs)
}
