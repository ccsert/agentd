package spi

import (
	"context"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

// RecordBatchAppender is an optional Store capability. It appends records in
// order within one transaction. An empty batch is a no-op.
type RecordBatchAppender interface {
	AppendRecords(ctx context.Context, records []*agentdv1.RecordEnvelope) error
}
