package transport

import (
	"context"
	"errors"
	"io"
	"sync/atomic"
	"time"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
	"golang.org/x/sync/errgroup"
)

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
	type pendingCommand struct {
		cmd  *agentdv1.CommandEnvelope
		done <-chan struct{}
	}
	commands := make(chan pendingCommand, 32)
	sendResult := func(result *agentdv1.CommandResult) error {
		select {
		case results <- result:
			return nil
		case <-streamCtx.Done():
			return streamCtx.Err()
		}
	}
	group.Go(func() error {
		for {
			select {
			case <-streamCtx.Done():
				return streamCtx.Err()
			case command := <-commands:
				if command.done != nil {
					select {
					case <-command.done:
					case <-streamCtx.Done():
						return streamCtx.Err()
					}
				}
				result, err := t.executeCommand(streamCtx, command.cmd)
				if err != nil {
					return err
				}
				if err := sendResult(result); err != nil {
					return err
				}
			}
		}
	})
	group.Go(func() error { return t.sendAttach(streamCtx, reg, stream, results) })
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
			case *agentdv1.AttachResponse_Command:
				result, done := reg.claims.pendingCommand(msg.Command)
				if result != nil {
					if err := sendResult(result); err != nil {
						return err
					}
					continue
				}
				select {
				case commands <- pendingCommand{cmd: msg.Command, done: done}:
				default:
					return errors.New("Attach command queue is full")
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
	t.startSyncWorkers(group, streamCtx, reg, ready)
	err := group.Wait()
	if cause := context.Cause(ctx); cause != nil {
		err = cause
	}
	return attached.Load(), err
}

func (t *TunnelClient) sendAttach(
	ctx context.Context, reg *registration,
	stream *connect.BidiStreamForClient[agentdv1.AttachRequest, agentdv1.AttachResponse],
	results <-chan *agentdv1.CommandResult,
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
