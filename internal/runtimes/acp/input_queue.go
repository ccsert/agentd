package acp

import (
	"context"

	"agentd.dev/agentd/internal/inputqueue"
	"agentd.dev/agentd/internal/spi"
	acpsdk "github.com/coder/acp-go-sdk"
)

var _ spi.InputQueueSession = (*acpSession)(nil)

var acpQueueOps = inputqueue.Ops[promptInput]{
	Snapshot: func(in promptInput) spi.QueuedInput {
		return spi.QueuedInput{
			InputID:  in.id,
			Text:     in.snapshotText,
			Editable: in.editable,
			Sender:   in.sender,
		}
	},
	Edit: func(in *promptInput, text string) error {
		in.text = text
		in.snapshotText = text
		in.parts = nil
		in.blocks = []acpsdk.ContentBlock{acpsdk.TextBlock(text)}
		return nil
	},
}

func (s *acpSession) WithInputQueue(ctx context.Context, fn func([]spi.QueuedInput) (spi.QueueChange, error)) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.closing || s.parked || disconnected(s.stopping) {
		return errSessionClosed
	}
	return inputqueue.With(&s.queue, acpQueueOps, fn)
}
