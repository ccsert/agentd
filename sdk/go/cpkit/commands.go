package cpkit

import (
	"context"
	"errors"
	"strings"
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type command struct {
	envelope *pb.CommandEnvelope
	sent     bool
	result   *pb.CommandResult
}

// AnswerInteraction queues an answer for the daemon and waits for its receipt.
// Use a stable commandID to resume waiting after cancellation or a timeout.
func (k *Kit) AnswerInteraction(ctx context.Context, runID, commandID string, sender *pb.ActorRef, answer *pb.AnswerInteractionCommand) (*pb.CommandResult, error) {
	if answer.GetRequestId() == "" {
		return nil, invalid("request_id is required")
	}
	return k.dispatch(ctx, &pb.CommandEnvelope{RunId: runID, CommandId: commandID, Sender: sender,
		Command: &pb.CommandEnvelope_AnswerInteraction{AnswerInteraction: answer}})
}

// DeliverInput queues a follow-up or steer input for the daemon and waits for its receipt.
// Use a stable commandID to resume waiting after cancellation or a timeout.
func (k *Kit) DeliverInput(ctx context.Context, runID, commandID string, sender *pb.ActorRef, input *pb.DeliverInputCommand) (*pb.CommandResult, error) {
	if strings.TrimSpace(input.GetContent()) == "" && len(input.GetParts()) == 0 {
		return nil, invalid("input content or parts required")
	}
	return k.dispatch(ctx, &pb.CommandEnvelope{RunId: runID, CommandId: commandID, Sender: sender,
		Command: &pb.CommandEnvelope_DeliverInput{DeliverInput: input}})
}

// AbortTurn queues an active-turn abort command for the daemon and waits for its receipt.
// Use a stable commandID to resume waiting after cancellation or a timeout.
func (k *Kit) AbortTurn(ctx context.Context, runID, commandID string, sender *pb.ActorRef, reason string) (*pb.CommandResult, error) {
	return k.dispatch(ctx, &pb.CommandEnvelope{RunId: runID, CommandId: commandID, Sender: sender,
		Command: &pb.CommandEnvelope_Abort{Abort: &pb.AbortCommand{Reason: reason}}})
}

// WithdrawInput queues a withdrawal request for a pending queued input and waits for its receipt.
// Use a stable commandID to resume waiting after cancellation or a timeout.
func (k *Kit) WithdrawInput(ctx context.Context, runID, commandID string, sender *pb.ActorRef, inputID string) (*pb.CommandResult, error) {
	if strings.TrimSpace(inputID) == "" {
		return nil, invalid("input_id is required")
	}
	return k.dispatch(ctx, &pb.CommandEnvelope{RunId: runID, CommandId: commandID, Sender: sender,
		Command: &pb.CommandEnvelope_Withdraw{Withdraw: &pb.WithdrawCommand{InputId: inputID}}})
}

// CompactSession queues a session compaction request and waits for its receipt.
// Use a stable commandID to resume waiting after cancellation or a timeout.
func (k *Kit) CompactSession(ctx context.Context, runID, commandID string, sender *pb.ActorRef, instructions string) (*pb.CommandResult, error) {
	return k.dispatch(ctx, &pb.CommandEnvelope{RunId: runID, CommandId: commandID, Sender: sender,
		Command: &pb.CommandEnvelope_Compact{Compact: &pb.CompactCommand{Instructions: instructions}}})
}

// CancelRun cancels an unclaimed Run immediately or waits for a daemon receipt.
// An accepted receipt confirms delivery. Use WatchRun for terminal completion.
func (k *Kit) CancelRun(ctx context.Context, runID, commandID string, sender *pb.ActorRef, reason string, force bool) (*pb.CommandResult, error) {
	return k.dispatch(ctx, &pb.CommandEnvelope{RunId: runID, CommandId: commandID, Sender: sender,
		Command: &pb.CommandEnvelope_CancelRun{CancelRun: &pb.CancelRunCommand{Reason: reason, ForceKill: force}}})
}

func (k *Kit) dispatch(ctx context.Context, envelope *pb.CommandEnvelope) (*pb.CommandResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if envelope.GetCommandId() == "" {
		return nil, invalid("command_id is required")
	}
	k.mu.Lock()
	r := k.runs[envelope.GetRunId()]
	if r == nil {
		k.mu.Unlock()
		return nil, missing("run")
	}
	entry, err := k.enqueueLocked(r, envelope)
	k.mu.Unlock()
	if err != nil {
		return nil, err
	}
	for {
		k.mu.Lock()
		if entry.result != nil {
			result := proto.CloneOf(entry.result)
			k.mu.Unlock()
			return result, nil
		}
		k.expireLocked(r, time.Now())
		if r.walDone && r.completion.GetMachineId() == "" {
			k.mu.Unlock()
			return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New("run lease expired before command acknowledgment"))
		}
		deadline, changed := r.expires, k.changed
		if r.completion != nil {
			if !entry.sent {
				k.mu.Unlock()
				return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New("run completed before command delivery"))
			}
			deadline = time.Time{}
		}
		k.mu.Unlock()
		if err := waitChange(ctx, changed, deadline); err != nil {
			return nil, err
		}
	}
}

func (k *Kit) enqueueLocked(r *run, incoming *pb.CommandEnvelope) (*command, error) {
	envelope := proto.CloneOf(incoming)
	envelope.SessionId = r.spec.GetSessionId()
	if previous := r.commands[incoming.GetCommandId()]; previous != nil {
		envelope.IssuedAt = previous.envelope.GetIssuedAt()
		if !proto.Equal(envelope, previous.envelope) {
			return nil, connect.NewError(connect.CodeAlreadyExists, errors.New("command ID already exists for a different payload"))
		}
		return previous, nil
	}
	queuedCancel := r.state == pb.RunState_RUN_STATE_QUEUED && envelope.GetCancelRun() != nil
	if !queuedCancel && !r.active(r.machine, time.Now()) {
		return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New("run has no active lease"))
	}
	if answer := envelope.GetAnswerInteraction(); answer != nil {
		found := false
		for key := range r.interactions {
			if answer.GetRequestId() == key.request {
				found = true
				break
			}
		}
		if !found {
			return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New("interaction is not pending"))
		}
	}
	envelope.IssuedAt = timestamppb.Now()
	entry := &command{envelope: envelope}
	r.commands[envelope.GetCommandId()] = entry
	r.commandOrder = append(r.commandOrder, entry)
	if queuedCancel {
		entry.result = &pb.CommandResult{
			RunId: envelope.GetRunId(), CommandId: envelope.GetCommandId(), Accepted: true, ProcessedAt: envelope.GetIssuedAt(),
		}
		r.walDone = true
		k.finishLocked(r, &pb.CompleteRunRequest{
			RunId: envelope.GetRunId(), LeaseEpoch: k.epoch, CompletedAt: envelope.GetIssuedAt(),
			TerminalState: pb.RunState_RUN_STATE_CANCELLED, CleanupState: pb.CleanupState_CLEANUP_STATE_CONFIRMED,
			Failure: &pb.FailureDetail{Code: pb.FailureCode_FAILURE_CODE_CANCELLED, Message: envelope.GetCancelRun().GetReason()},
		})
	}
	k.notifyLocked()
	return entry, nil
}

func (k *Kit) PollCommands(ctx context.Context, req *connect.Request[pb.PollCommandsRequest]) (*connect.Response[pb.PollCommandsResponse], error) {
	id := req.Msg.GetMachineId()
	if err := k.authenticate(ctx, id, req.Header()); err != nil {
		return nil, err
	}
	deadline := pollDeadline(req.Msg.GetWaitSeconds())
	for {
		k.mu.Lock()
		if _, ok := k.machines[id]; !ok {
			k.mu.Unlock()
			return nil, missing("machine")
		}
		res := &pb.PollCommandsResponse{}
		now := time.Now()
		for _, runID := range req.Msg.GetActiveRunIds() {
			r := k.runs[runID]
			if !r.active(id, now) {
				continue
			}
			k.confirmLocked(r)
			for _, entry := range r.commandOrder {
				if len(res.Commands) >= 64 {
					break
				}
				if entry.result == nil {
					entry.sent = true
					res.Commands = append(res.Commands, proto.CloneOf(entry.envelope))
				}
			}
		}
		changed := k.changed
		k.mu.Unlock()
		if len(res.Commands) > 0 || !now.Before(deadline) {
			return connect.NewResponse(res), nil
		}
		if err := waitChange(ctx, changed, deadline); err != nil {
			return nil, err
		}
	}
}

func (k *Kit) AckCommand(ctx context.Context, req *connect.Request[pb.AckCommandRequest]) (*connect.Response[pb.AckCommandResponse], error) {
	id := req.Msg.GetMachineId()
	if err := k.authenticate(ctx, id, req.Header()); err != nil {
		return nil, err
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	result := req.Msg.GetResult()
	r := k.runs[result.GetRunId()]
	epoch := req.Msg.GetLeaseEpoch()
	// v0.18.2 and current polling clients omit the epoch. The entry belongs
	// to an authenticated machine and to this instance's single Run lease.
	if !r.accepts(id, time.Now()) || (epoch != 0 && epoch != k.epoch) {
		return connect.NewResponse(&pb.AckCommandResponse{Fenced: true}), nil
	}
	entry := r.commands[result.GetCommandId()]
	if entry == nil || !entry.sent {
		return connect.NewResponse(&pb.AckCommandResponse{}), nil
	}
	duplicate := entry.result != nil
	if !duplicate {
		entry.result = proto.CloneOf(result)
		k.notifyLocked()
	}
	return connect.NewResponse(&pb.AckCommandResponse{Accepted: true, Duplicate: duplicate}), nil
}
