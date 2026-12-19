package spi

import (
	"context"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

// QueuedInput describes an input still owned by the driver's local queue.
type QueuedInput struct {
	InputID, Text string
	Editable      bool
	Sender        *pb.ActorRef
}

// QueueChange is returned by the kernel after validating the snapshot.
// Kind is empty for a read, or "edit", "withdraw", "up", "down".
type QueueChange struct {
	Kind  string
	Index int
	Text  string
}

// InputQueueSession applies the callback's change before releasing the
// dequeue lock. The callback never calls back into the driver or does I/O.
type InputQueueSession interface {
	WithInputQueue(context.Context, func([]QueuedInput) (QueueChange, error)) error
}
