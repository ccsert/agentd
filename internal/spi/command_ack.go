package spi

import (
	"context"
	"crypto/sha256"
	"fmt"
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

// CommandAck refers to a stored, already redacted execution result. Key is
// the deduplication key, independent of any redaction applied to the result.
type CommandAck struct {
	Key        string
	Result     *pb.CommandResult
	LeaseEpoch int64
	Failures   int64
}

func CommandReceiptKey(id string) string {
	return fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(id)))
}

type CommandAckStore interface {
	// GetCommandAck looks up the original polling binding by CommandReceiptKey,
	// independent of its retry deadline. Settled results keep the same binding
	// until normal history retention removes the underlying receipt.
	GetCommandAck(ctx context.Context, key string) (target string, ack CommandAck, found bool, err error)
	SaveCommandResultForAck(ctx context.Context, result *pb.CommandResult, commandID, target string, epoch int64, due time.Time) error
	ListCommandAcks(ctx context.Context, target string, now time.Time, limit int64) ([]CommandAck, error)
	RemoveCommandAck(ctx context.Context, target, key string, epoch int64) error
	RetryCommandAck(ctx context.Context, target, key string, epoch int64, due time.Time) error
}
