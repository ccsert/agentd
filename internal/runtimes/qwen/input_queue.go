package qwen

import (
	"context"

	"agentd.dev/agentd/internal/inputqueue"
	"agentd.dev/agentd/internal/spi"
)

var _ spi.InputQueueSession = (*session)(nil)

var qwenQueueOps = inputqueue.Ops[input]{
	Snapshot: func(in input) spi.QueuedInput {
		return spi.QueuedInput{
			InputID:  in.id,
			Text:     in.text,
			Editable: true,
			Sender:   in.sender,
		}
	},
	Edit: func(in *input, text string) error {
		if len(text) > maxFrame/8 {
			return unsupported("text over 1 MiB")
		}
		in.text = text
		return nil
	},
}

func (s *session) WithInputQueue(ctx context.Context, fn func([]spi.QueuedInput) (spi.QueueChange, error)) error {
	return s.call(ctx, func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if s.fatal != nil {
			return s.fatal
		}
		return inputqueue.With(&s.queue, qwenQueueOps, fn)
	})
}
