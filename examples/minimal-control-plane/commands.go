package main

import (
	"context"
	"errors"
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func (m *minimalCP) queueCommand(id string, cmd *pb.CommandEnvelope) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	r := m.runs[id]
	if r == nil {
		return "", notFound("run")
	}
	if !m.canCommand(r, r.owner, time.Now()) {
		reason := "run has no active lease"
		if r.local != nil {
			reason = "local run must be active, shared and fully synced with collaboration allowed by policy"
		}
		return "", connect.NewError(connect.CodeFailedPrecondition, errors.New(reason))
	}
	cmd.RunId, cmd.SessionId = id, r.identity().SessionID
	cmd.CommandId, cmd.IssuedAt = uuid.NewString(), timestamppb.Now()
	entry := &queuedCommand{envelope: cmd, epoch: r.epoch}
	r.commands = append(r.commands, entry)
	m.commands[cmd.CommandId] = entry
	m.notify()
	return cmd.CommandId, nil
}

func (m *minimalCP) PollCommands(ctx context.Context, req *connect.Request[pb.PollCommandsRequest]) (*connect.Response[pb.PollCommandsResponse], error) {
	id := req.Msg.GetMachineId()
	deadline := waitDeadline(req.Msg.GetWaitSeconds())
	for {
		m.mu.Lock()
		peer := m.machines[id]
		if peer == nil || peer.descriptor.GetHeartbeatOnly() {
			m.mu.Unlock()
			return nil, notFound("machine")
		}
		resp := &pb.PollCommandsResponse{}
		now := time.Now()
		if peer.attached == nil {
			for _, runID := range req.Msg.GetActiveRunIds() {
				r := m.runs[runID]
				if m.canCommand(r, id, now) {
					resp.Commands = append(resp.Commands, r.pendingCommands(nil)...)
				}
			}
		}
		changed := m.changed
		m.mu.Unlock()
		if len(resp.Commands) > 0 {
			return connect.NewResponse(resp), nil
		}
		more, err := waitChange(ctx, changed, deadline)
		if err != nil {
			return nil, err
		}
		if !more {
			return connect.NewResponse(resp), nil
		}
	}
}

// canCommand runs under m.mu and keeps local command routing separate from
// lease reconciliation and assignment.
func (m *minimalCP) canCommand(r *runRecord, owner string, now time.Time) bool {
	if r == nil || r.local == nil {
		return r.active(owner, now)
	}
	return r.owner == owner && r.sharesLocalRun() && m.allowsLocalCollaboration() &&
		(r.state == pb.RunState_RUN_STATE_RUNNING || r.state == pb.RunState_RUN_STATE_WAITING_INTERACTION)
}

// Polling can redeliver until acknowledged. A live Attach delivers once per
// stream; pending commands are replayed when the machine reconnects.
func (r *runRecord) pendingCommands(stream *attachment) []*pb.CommandEnvelope {
	var pending []*pb.CommandEnvelope
	for _, cmd := range r.commands {
		if cmd.epoch == r.epoch && cmd.result == nil && (stream == nil || cmd.sentOn != stream) {
			cmd.sentOn = stream
			pending = append(pending, cmd.envelope)
		}
	}
	return pending
}

func (m *minimalCP) AckCommand(_ context.Context, req *connect.Request[pb.AckCommandRequest]) (*connect.Response[pb.AckCommandResponse], error) {
	return connect.NewResponse(&pb.AckCommandResponse{Accepted: m.ack(req.Msg.GetMachineId(), req.Msg.GetResult())}), nil
}

func (m *minimalCP) ack(id string, result *pb.CommandResult) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	cmd := m.commands[result.GetCommandId()]
	r := m.runs[result.GetRunId()]
	if cmd == nil || r == nil || cmd.envelope.GetRunId() != result.GetRunId() {
		return false
	}
	if r.local != nil {
		if r.owner != id {
			return false
		}
	} else if !r.accepts(id, cmd.epoch, time.Now()) {
		return false
	}
	if cmd.result == nil {
		cmd.result = result
		m.notify()
	}
	return true
}

func steer(content string, mode pb.DeliveryMode) *pb.CommandEnvelope {
	return &pb.CommandEnvelope{Command: &pb.CommandEnvelope_DeliverInput{DeliverInput: &pb.DeliverInputCommand{
		InputId: uuid.NewString(), Content: content, Mode: mode,
	}}}
}

func abort(reason string) *pb.CommandEnvelope {
	return &pb.CommandEnvelope{Command: &pb.CommandEnvelope_Abort{Abort: &pb.AbortCommand{Reason: reason}}}
}

func compact(instructions string) *pb.CommandEnvelope {
	return &pb.CommandEnvelope{Command: &pb.CommandEnvelope_Compact{Compact: &pb.CompactCommand{Instructions: instructions}}}
}

func cancelRun(reason string, force bool) *pb.CommandEnvelope {
	return &pb.CommandEnvelope{Command: &pb.CommandEnvelope_CancelRun{CancelRun: &pb.CancelRunCommand{
		Reason: reason, ForceKill: force,
	}}}
}
