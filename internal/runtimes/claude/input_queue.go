package claude

import (
	"context"

	"agentd.dev/agentd/internal/inputqueue"
	"agentd.dev/agentd/internal/spi"
)

var _ spi.InputQueueSession = (*session)(nil)

var claudeQueueOps = inputqueue.Ops[input]{
	Snapshot: func(in input) spi.QueuedInput {
		return spi.QueuedInput{
			InputID:  in.id,
			Text:     in.snapshotText,
			Editable: in.editable,
			Sender:   in.sender,
		}
	},
	Edit: func(in *input, text string) error {
		in.content = text
		in.snapshotText = text
		in.blocks = nil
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
	if s.isStopping() || s.parked {
		return errClosed
	}
	return inputqueue.With(&s.queue, claudeQueueOps, fn)
}
