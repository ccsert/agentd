package transport

import (
	"context"
	"slices"
	"sync"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
)

const pollCommandConcurrency = 8

type polledRunResult struct {
	runID string
	err   error
}

// Only the poll loop mutates inFlight. A run keeps its slot through the
// last AckCommand, including across polls for other runs.
type commandPoller struct {
	tunnel   *TunnelClient
	reg      *registration
	workers  sync.WaitGroup
	inFlight map[string]bool
	done     chan polledRunResult
}

func newCommandPoller(t *TunnelClient, reg *registration) *commandPoller {
	return &commandPoller{
		tunnel: t, reg: reg, inFlight: make(map[string]bool),
		done: make(chan polledRunResult, pollCommandConcurrency),
	}
}

func (t *TunnelClient) pollCommands(ctx context.Context, reg *registration) error {
	p := newCommandPoller(t, reg)
	defer p.workers.Wait()
	return runPeriodic(ctx, syncInterval, p.poll)
}

func (p *commandPoller) finish(ctx context.Context) error {
	select {
	case res := <-p.done:
		delete(p.inFlight, res.runID)
		return res.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *commandPoller) poll(ctx context.Context) error {
	for len(p.done) > 0 {
		if err := p.finish(ctx); err != nil {
			return err
		}
	}
	if len(p.inFlight) == pollCommandConcurrency {
		return nil
	}
	ids, err := p.tunnel.commandRunIDs(ctx, p.reg.claims)
	if err != nil {
		return err
	}
	wait := int32(5)
	if len(p.inFlight) > 0 {
		// A long poll would leave just-finished runs out for five seconds.
		wait = 0
		ids = slices.DeleteFunc(ids, func(id string) bool { return p.inFlight[id] })
	}
	if len(ids) == 0 {
		return nil
	}
	rpcCtx, cancel := context.WithTimeout(ctx, rpcTimeout)
	resp, err := p.reg.client.PollCommands(rpcCtx, connect.NewRequest(&agentdv1.PollCommandsRequest{
		MachineId: p.reg.machineID, ActiveRunIds: ids, WaitSeconds: wait,
	}))
	cancel()
	if err != nil {
		return err
	}
	// Do not cancel unrelated runs on the first failure. Finish scheduling
	// this response, then reconnect for unacknowledged commands.
	var firstErr error
	for _, batch := range pollCommandBatches(ids, resp.Msg.GetCommands(), p.inFlight) {
		if len(p.inFlight) == pollCommandConcurrency {
			if err := p.finish(ctx); firstErr == nil {
				firstErr = err
			}
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		id := batch[0].GetRunId()
		p.inFlight[id] = true
		p.workers.Go(func() {
			err := p.tunnel.processPolledRun(ctx, p.reg, batch)
			// One buffered result per slot so cancellation cannot strand a sender.
			p.done <- polledRunResult{runID: id, err: err}
		})
	}
	return firstErr
}

// Group by run in first-seen order. Check the request snapshot even if the
// peer ignored its filter and an earlier worker finishes while scheduling.
// Node-level PrepareRuntime commands carry an empty run_id and are admitted
// unless another node-level batch is already in flight.
func pollCommandBatches(ids []string, commands []*agentdv1.CommandEnvelope, inFlight map[string]bool) [][]*agentdv1.CommandEnvelope {
	if len(commands) == 0 {
		return nil
	}
	indices := make(map[string]int, len(ids)+1)
	for _, id := range ids {
		indices[id] = -1
	}
	if !inFlight[""] {
		indices[""] = -1
	}
	var batches [][]*agentdv1.CommandEnvelope
	for _, cmd := range commands {
		id := cmd.GetRunId()
		if id == "" && cmd.GetPrepareRuntime() == nil {
			continue
		}
		i, ok := indices[id]
		if !ok {
			continue
		}
		if i == -1 {
			i = len(batches)
			indices[id] = i
			batches = append(batches, nil)
		}
		batches[i] = append(batches[i], cmd)
	}
	return batches
}

func (t *TunnelClient) processPolledRun(ctx context.Context, reg *registration, batch []*agentdv1.CommandEnvelope) error {
	for _, cmd := range batch {
		if err := ctx.Err(); err != nil {
			return err
		}
		// A stale cancellation must not interrupt a newer claim.
		if replayed, err := t.replayPolledCommand(ctx, reg, cmd); err != nil {
			return err
		} else if replayed {
			continue
		}
		result, wait, epoch := reg.claims.pendingCommandWithEpoch(cmd, true)
		if wait != nil {
			// Retry this command and its successors in order after startup.
			return nil
		}
		if result != nil {
			// Startup cancellation is provisional. Deduplicating it here could
			// suppress the actual cancellation if the driver finishes opening.
			if err := t.sendTransientAck(ctx, reg, t.kernel.RedactedCommandResult(result), epoch); err != nil {
				return err
			}
			continue
		}
		if err := t.deliverPolledCommand(ctx, reg, cmd); err != nil {
			return err
		}
	}
	return nil
}
