package transport

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	maxAttachCommandRuns    = 32
	maxAttachCommandsPerRun = 64
	maxAttachCommands       = 256
)

type attachCommand struct {
	cmd              *agentdv1.CommandEnvelope
	interruptStartup bool
}

type attachCommands struct {
	mu      sync.Mutex
	runs    map[string][]attachCommand
	pending int // Includes commands currently waiting, executing, or publishing a result.
}

func (t *TunnelClient) serveAttach(ctx context.Context, reg *registration) (bool, error) {
	defer t.setConnected(ctx, false)
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	group, streamCtx := errgroup.WithContext(ctx)
	reg.claims = t.startClaimPool(streamCtx, reg)
	defer reg.claims.wg.Wait()
	stream := t.attach.Attach(streamCtx)
	if t.token != "" {
		stream.RequestHeader().Set("Authorization", "Bearer "+t.token)
	}

	// A proxy can accept the request and buffer the response indefinitely.
	timeout := max(3*reg.heartbeat, 5*time.Second)
	watchdog := time.AfterFunc(timeout, func() { cancel(errors.New("Attach response timed out")) })
	defer watchdog.Stop()

	var attached atomic.Bool
	ready := make(chan struct{})
	results := make(chan *agentdv1.CommandResult, 32)
	ackWake := make(chan struct{}, 1)
	commands := attachCommands{runs: make(map[string][]attachCommand)}
	sendResult := func(result *agentdv1.CommandResult) error {
		select {
		case results <- result:
			return nil
		case <-streamCtx.Done():
			return streamCtx.Err()
		}
	}
	runCommand := func(command attachCommand) error {
		return t.runAttachCommand(streamCtx, reg, command, sendResult)
	}
	group.Go(func() error { return t.sendAttach(streamCtx, reg, stream, results, ackWake) })
	group.Go(func() error {
		defer func() { _ = stream.CloseResponse() }()
		for {
			resp, err := stream.Receive()
			if err != nil {
				return err
			}
			watchdog.Reset(timeout)
			if !attached.Swap(true) {
				t.setConnected(streamCtx, true)
				close(ready)
			}
			switch msg := resp.GetMessage().(type) {
			case *agentdv1.AttachResponse_AssignRun:
				if err := t.enqueueClaim(streamCtx, reg, reg.claims, msg.AssignRun); err != nil {
					return err
				}
				// Confirm newly claimed runs promptly via heartbeat so the control
				// plane does not replay the assignment while workspace/runtime startup runs.
				select {
				case ackWake <- struct{}{}:
				default:
				}
			case *agentdv1.AttachResponse_Command:
				if err := commands.enqueue(group, msg.Command, runCommand, sendResult); err != nil {
					return err
				}
			case *agentdv1.AttachResponse_Heartbeat:
				if err := t.applyHeartbeat(reg, msg.Heartbeat); err != nil {
					return err
				}
			case *agentdv1.AttachResponse_EventsAck, *agentdv1.AttachResponse_CompleteAck:
				// Attach acknowledgments have no correlation fields. Durable
				// sync uses unary calls where each reply identifies its request.
				t.logger.Debug("ignoring unsolicited Attach acknowledgment")
			}
		}
	})
	stopSync := t.startSyncWorkers(group, streamCtx, reg, ready)
	defer stopSync()
	err := group.Wait()
	if cause := context.Cause(ctx); cause != nil {
		err = cause
	}
	return attached.Load(), err
}

func (q *attachCommands) enqueue(
	group *errgroup.Group, cmd *agentdv1.CommandEnvelope,
	run func(attachCommand) error, sendResult func(*agentdv1.CommandResult) error,
) error {
	id := cmd.GetRunId()
	q.mu.Lock()
	queue, running := q.runs[id]
	if q.pending >= maxAttachCommands || len(queue) >= maxAttachCommandsPerRun ||
		(!running && len(q.runs) >= maxAttachCommandRuns) {
		q.mu.Unlock()
		return sendResult(&agentdv1.CommandResult{
			RunId: id, CommandId: cmd.GetCommandId(), ProcessedAt: timestamppb.Now(),
			DeliveryStatus: agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_BUSY,
			Failure: &agentdv1.FailureDetail{
				Code: agentdv1.FailureCode_FAILURE_CODE_RATE_LIMITED, Message: "Attach command queue is full", Retryable: true,
			},
		})
	}
	// Only the first command may interrupt a pending claim. Later commands
	// must wait in order, including cancellation of the same run.
	q.runs[id] = append(queue, attachCommand{cmd: cmd, interruptStartup: !running})
	q.pending++
	q.mu.Unlock()
	if !running {
		group.Go(func() error { return q.drain(id, run) })
	}
	return nil
}

func (q *attachCommands) drain(id string, run func(attachCommand) error) error {
	q.mu.Lock()
	for len(q.runs[id]) > 0 {
		command := q.runs[id][0]
		q.mu.Unlock()
		if err := run(command); err != nil {
			return err
		}
		q.mu.Lock()
		q.runs[id][0] = attachCommand{}
		q.runs[id] = q.runs[id][1:]
		q.pending--
	}
	delete(q.runs, id)
	q.mu.Unlock()
	return nil
}

func (t *TunnelClient) runAttachCommand(ctx context.Context, reg *registration, command attachCommand, sendResult func(*agentdv1.CommandResult) error) error {
	// Look up any polling binding on this Run's worker, outside the receive
	// loop and before a cancellation can affect a preparing lease.
	cmd := command.cmd
	ack, err := t.pollingReceipt(ctx, reg, cmd)
	if errors.Is(err, errReceiptBinding) {
		return sendResult(t.rejectReceipt(cmd))
	}
	if err != nil {
		return err
	}
	if ack != nil {
		// Attach carries no epoch. An older receipt may only be replayed by
		// the unary delivery worker with its original epoch.
		epoch, err := t.commandLease(ctx, reg, cmd)
		if errors.Is(err, spi.ErrRunNotFound) || err == nil && epoch != ack.LeaseEpoch {
			return sendResult(t.rejectReceipt(cmd))
		}
		if err != nil {
			return err
		}
		return sendResult(ack.Result)
	}
	result, done := reg.claims.pendingCommand(cmd, command.interruptStartup)
	if done != nil {
		select {
		case <-done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if result == nil {
		result, err = t.executeCommand(ctx, cmd)
		if err != nil {
			return err
		}
	}
	return sendResult(result)
}

func (t *TunnelClient) sendAttach(
	ctx context.Context, reg *registration,
	stream *connect.BidiStreamForClient[agentdv1.AttachRequest, agentdv1.AttachResponse],
	results <-chan *agentdv1.CommandResult,
	ackWake <-chan struct{},
) error {
	defer func() { _ = stream.CloseRequest() }()
	sendHeartbeat := func() error {
		hb, err := t.heartbeat(ctx, reg)
		if err != nil {
			return err
		}
		return stream.Send(&agentdv1.AttachRequest{
			MachineId: reg.machineID, Message: &agentdv1.AttachRequest_Heartbeat{Heartbeat: hb},
		})
	}
	err := sendHeartbeat()
	ticker := time.NewTicker(reg.heartbeat)
	defer ticker.Stop()
	for err == nil {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			err = sendHeartbeat()
		case <-ackWake:
			err = sendHeartbeat()
		case result := <-results:
			err = stream.Send(&agentdv1.AttachRequest{
				MachineId: reg.machineID, Message: &agentdv1.AttachRequest_CommandResult{CommandResult: result},
			})
		}
	}
	// Connect returns EOF on Send when the remote error must be read via Receive.
	if errors.Is(err, io.EOF) {
		return nil
	}
	return err
}
