package spi

import (
	"context"
	"time"
)

// RunUsageQuery identifies a run whose runtime may expose persisted context
// window statistics when upstream stream events omitted them.
type RunUsageQuery struct {
	RunID               string
	SessionID           string
	RuntimeID           string
	NativeSessionHandle string
	Workdir             string
	StartedAt           time.Time
	UpdatedAt           time.Time
	CompletedAt         *time.Time
}

// ContextUsage is a read-only snapshot of a session's native context window
// occupancy read outside the event stream.
type ContextUsage struct {
	UsedTokens   int64
	WindowTokens int64
}

// ContextUsageReader is optionally implemented by RuntimeDrivers that can read
// native context window statistics for a run when stream events omit them.
type ContextUsageReader interface {
	ReadContextUsage(ctx context.Context, query RunUsageQuery) (*ContextUsage, error)
}

// ReadContextUsage dispatches to an optional ContextUsageReader registered for
// query.RuntimeID. Missing drivers, unimplemented readers, and empty results
// return (nil, nil).
func (r *RuntimeRegistry) ReadContextUsage(ctx context.Context, query RunUsageQuery) (*ContextUsage, error) {
	if r == nil || ctx.Err() != nil || query.RuntimeID == "" || query.NativeSessionHandle == "" || query.Workdir == "" {
		return nil, nil
	}
	driver, ok := r.Get(query.RuntimeID)
	if !ok {
		return nil, nil
	}
	reader, ok := driver.(ContextUsageReader)
	if !ok {
		return nil, nil
	}
	usage, err := reader.ReadContextUsage(ctx, query)
	if err != nil || usage == nil {
		return nil, err
	}
	if usage.UsedTokens < 0 || usage.WindowTokens < 0 || (usage.UsedTokens == 0 && usage.WindowTokens == 0) {
		return nil, nil
	}
	return usage, nil
}
