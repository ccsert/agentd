package spi

import (
	"context"
	"errors"
	"time"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

var (
	ErrRunNotFound    = errors.New("run not found")
	ErrStreamNotFound = errors.New("event stream not found")
)

// RunRecord is the storage-agnostic durable run state read/written by internal/core.
type RunRecord struct {
	RunID               string
	SessionID           string
	RuntimeID           string
	StreamID            string
	LeaseEpoch          int64
	State               agentdv1.RunState
	CleanupState        agentdv1.CleanupState
	NativeSessionHandle string
	Workdir             string
	StartedAt           time.Time
	UpdatedAt           time.Time
	CompletedAt         *time.Time
}

type UnackedStream struct {
	StreamID   string
	RunID      string
	SessionID  string
	LatestSeq  uint64
	AckedSeq   uint64
	LeaseEpoch int64
}

type LeasedRun struct {
	RunID      string
	LeaseEpoch int64
}

type TerminalAttempt struct {
	Request  *agentdv1.CompleteRunRequest
	Failures int64
}

// Store is the single persistence contract consumed by the micro-kernel so
// internal/core stays 100% free of SQLite or database/sql imports.
type Store interface {
	UpsertMachineState(ctx context.Context, profile, machineID, endpoint string) error
	GetMachineID(ctx context.Context, profile string) (string, bool, error)

	UpsertRun(ctx context.Context, rec RunRecord) error
	GetRun(ctx context.Context, runID string) (RunRecord, error)
	ListHeldRunIDs(ctx context.Context, limit int64) ([]string, error)
	ListLeasedRuns(ctx context.Context, limit int64) ([]LeasedRun, error)
	ListInterruptedRuns(ctx context.Context, limit int64) ([]RunRecord, error)
	// ListInterruptedRunsAfter continues the scan using the last row from the previous page.
	ListInterruptedRunsAfter(ctx context.Context, after RunRecord, limit int64) ([]RunRecord, error)
	RenewRunLease(ctx context.Context, runID string, previous, current int64) error
	FinishRun(ctx context.Context, rec RunRecord, terminal *agentdv1.RecordEnvelope, report *agentdv1.CompleteRunRequest, fenced bool) error

	CreateEventStream(ctx context.Context, streamID, parentStreamID, runID, sessionID string) error
	AppendRecord(ctx context.Context, env *agentdv1.RecordEnvelope) error
	ListUnackedEventStreams(ctx context.Context, limit int64) ([]UnackedStream, error)
	ListRecordsAfter(ctx context.Context, streamID string, afterSeq uint64, limit int64) ([]*agentdv1.RecordEnvelope, error)
	AdvanceAckedSeq(ctx context.Context, streamID string, ackedSeq uint64) error
	GetStreamCursor(ctx context.Context, streamID string) (latestSeq, ackedSeq uint64, err error)

	EnqueueTerminal(ctx context.Context, req *agentdv1.CompleteRunRequest) error
	ListPendingTerminals(ctx context.Context, limit int64) ([]*agentdv1.CompleteRunRequest, error)
	ListReadyTerminalAttempts(ctx context.Context, limit int64) ([]TerminalAttempt, error)
	MarkTerminalAcked(ctx context.Context, runID string) error
	RecordTerminalFailure(ctx context.Context, runID, errMsg string, quarantine bool, retryAfter time.Duration) error

	GetCommandResult(ctx context.Context, commandID string) (*agentdv1.CommandResult, bool, error)
	SaveCommandResult(ctx context.Context, res *agentdv1.CommandResult) error

	Close() error
}
