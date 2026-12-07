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
	if !r.active(r.owner, time.Now()) {
		return "", connect.NewError(connect.CodeFailedPrecondition, errors.New("run has no active lease"))
	}
	cmd.RunId, cmd.SessionId = id, r.spec.GetSessionId()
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
		if peer == nil {
			m.mu.Unlock()
			return nil, notFound("machine")
		}
		resp := &pb.PollCommandsResponse{}
		now := time.Now()
		if peer.attached == nil {
			for _, runID := range req.Msg.GetActiveRunIds() {
				r := m.runs[runID]
				if r.active(id, now) {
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
	if cmd == nil || cmd.envelope.GetRunId() != result.GetRunId() || !r.accepts(id, cmd.epoch, time.Now()) {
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

func cancelRun(reason string, force bool) *pb.CommandEnvelope {
	return &pb.CommandEnvelope{Command: &pb.CommandEnvelope_CancelRun{CancelRun: &pb.CancelRunCommand{
		Reason: reason, ForceKill: force,
	}}}
}
