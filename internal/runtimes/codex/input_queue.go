package codex

import (
	"context"

	"agentd.dev/agentd/internal/inputqueue"
	"agentd.dev/agentd/internal/spi"
)

var _ spi.InputQueueSession = (*session)(nil)

var codexQueueOps = inputqueue.Ops[delivery]{
	Snapshot: func(d delivery) spi.QueuedInput {
		return spi.QueuedInput{
			InputID:  d.inputID,
			Text:     d.snapshotText,
			Editable: d.editable,
			Sender:   d.sender,
		}
	},
	Edit: func(d *delivery, text string) error {
		updated := text
		d.content = text
		d.snapshotText = text
		d.items = []turnInputItem{{Type: "text", Text: &updated}}
		return nil
	},
}

func (s *session) WithInputQueue(ctx context.Context, fn func([]spi.QueuedInput) (spi.QueueChange, error)) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.stopped() || s.eventsClosed || s.parked {
		return errSessionClosed
	}
	return inputqueue.With(&s.queue, codexQueueOps, fn)
}
