package spi

import (
	"context"
	"errors"
	"time"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

var (
	ErrRunNotFound           = errors.New("run not found")
	ErrStreamNotFound        = errors.New("event stream not found")
	ErrRunHybridMetaNotFound = errors.New("run hybrid metadata not found")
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
	InteractionPolicy   *agentdv1.RunInteractionPolicy
}

type RunInspection struct {
	RunRecord
	PendingInteractions          []*agentdv1.InteractionRequest
	PendingInteractionsTruncated bool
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

// RunHybridMeta is the persisted collaboration and local sync state for a run.
// The store assigns both revisions and UpdatedAt.
type RunHybridMeta struct {
	WorkspaceGroup    string
	AgentVisibility   agentdv1.AgentVisibility
	RunID             string
	Origin            agentdv1.RunOrigin
	CollaborationMode agentdv1.CollaborationMode
	LocalSyncMode     agentdv1.LocalSyncMode
	Model             string
	WorkspaceSummary  *agentdv1.WorkspaceSummary
	CorrelationRef    map[string]string
	Metadata          map[string]string
	FinalSummary      string
	AppliedSkills     []*agentdv1.SkillReceipt
	StructuredOutput  *agentdv1.StructuredOutputResult
	RecoveryHandoff   *agentdv1.RecoveryHandoff
	SyncRevision      int64
	AckedSyncRevision int64
	UpdatedAt         time.Time
}

type RunListCursor struct {
	StartedAt time.Time
	RunID     string
}

type RunListFilter struct {
	WorkspaceGroup string
	Origin         agentdv1.RunOrigin
	States         []agentdv1.RunState
	SessionID      string
	Limit          int64
	After          *RunListCursor
}

type PendingLocalRunSync struct {
	RetryAt      time.Time
	Failures     int64
	Run          *agentdv1.RunSummary
	FinalSummary string
	SyncRevision int64
}

type LocalUnackedStream struct {
	StreamID  string
	RunID     string
	SessionID string
	LatestSeq uint64
	AckedSeq  uint64
	Terminal  bool
}

// TerminalRunMetadata is committed with the run and its terminal WAL record.
type TerminalRunMetadata struct {
	FinalSummary     string
	WorkspaceSummary *agentdv1.WorkspaceSummary
	AppliedSkills    []*agentdv1.SkillReceipt
	StructuredOutput *agentdv1.StructuredOutputResult
	RecoveryHandoff  *agentdv1.RecoveryHandoff
}

// Store composes the persistence contracts consumed by the micro-kernel.
type Store interface {
	RunStore
	EventStore
	InteractionStore
	HybridSyncStore
	IdempotencyStore
	CommandAckStore
	ArtifactInventoryStore
	Close() error
}

// RunStore persists run and session state, queries, and retention.
type RunStore interface {
	UpsertRun(ctx context.Context, rec RunRecord) error
	GetRun(ctx context.Context, runID string) (RunRecord, error)
	// ListRuns returns the newest page strictly after filter.After, when present.
	ListRuns(ctx context.Context, filter RunListFilter) ([]*agentdv1.RunSummary, error)
	ListRunsByWorkspaceGroup(ctx context.Context, group, excludeRunID string, limit int64, cursor ...string) ([]*agentdv1.SiblingRunInfo, error)
	ListActiveWorkdirs(ctx context.Context, limit int64) ([]string, error)
	ListInterruptedRuns(ctx context.Context, limit int64) ([]RunRecord, error)
	// ListInterruptedRunsAfter continues the scan using the last row from the previous page.
	ListInterruptedRunsAfter(ctx context.Context, after RunRecord, limit int64) ([]RunRecord, error)
	PruneExpiredTerminalRuns(ctx context.Context, cutoff time.Time, dryRun bool, limit int64) (deletedRuns int64, deletedRecords int64, err error)
	// FinishRun atomically commits state, terminal WAL, metadata, and any terminal report.
	FinishRun(ctx context.Context, rec RunRecord, terminal *agentdv1.RecordEnvelope, report *agentdv1.CompleteRunRequest, fenced bool, metadata ...TerminalRunMetadata) error
}

// EventStore persists the event WAL and provides reads by stream cursor.
type EventStore interface {
	CreateEventStream(ctx context.Context, streamID, parentStreamID, runID, sessionID string) error
	// AppendRecord atomically persists the WAL and updates the current interaction projection.
	AppendRecord(ctx context.Context, env *agentdv1.RecordEnvelope) error
	ListRecordsAfter(ctx context.Context, streamID string, afterSeq uint64, limit int64) ([]*agentdv1.RecordEnvelope, error)
	GetStreamRunID(ctx context.Context, streamID string) (string, error)
	GetStreamCursor(ctx context.Context, streamID string) (latestSeq, ackedSeq uint64, err error)
}

// InteractionStore reads the run and its pending interaction projection together.
type InteractionStore interface {
	// Interaction requests and resolutions are projected on AppendRecord.
	InspectRun(ctx context.Context, runID string) (RunInspection, error)
}

const (
	LocalUploadRejectPermissionDenied = "permission_denied"
	LocalUploadRejectNotFound         = "not_found"
)

// HybridSyncStore persists enrollment, leases, outboxes, and control-plane sync state.
type HybridSyncStore interface {
	UpsertMachineState(ctx context.Context, profile, machineID, endpoint string) error
	GetMachineID(ctx context.Context, profile string) (string, bool, error)
	ListHeldRunIDs(ctx context.Context, limit int64) ([]string, error)
	ListLeasedRuns(ctx context.Context, limit int64) ([]LeasedRun, error)
	RenewRunLease(ctx context.Context, runID string, previous, current int64) error
	UpsertRunHybridMeta(ctx context.Context, meta RunHybridMeta) error
	GetRunHybridMeta(ctx context.Context, runID string) (RunHybridMeta, bool, error)
	UpdateRunCollaboration(ctx context.Context, runID string, mode agentdv1.CollaborationMode) error
	// MarkLocalRunSyncAcked acknowledges the revision read before sending the snapshot.
	MarkLocalRunSyncAcked(ctx context.Context, runID string, revision int64) error
	// DeferLocalRunSync only affects the still-pending snapshot at revision.
	DeferLocalRunSync(ctx context.Context, runID string, revision int64, retryAt time.Time) error
	// ListPendingLocalRunSyncs includes deferred snapshots in scheduling order.
	ListPendingLocalRunSyncs(ctx context.Context, limit int64) ([]PendingLocalRunSync, error)
	ListUnackedLocalEventStreams(ctx context.Context, limit int64) ([]LocalUnackedStream, error)
	RejectLocalEventStream(ctx context.Context, streamID, reason string) (bool, error)
	UpsertCapabilityBundle(ctx context.Context, profile string, bundle *agentdv1.CapabilityBundle, retryLocalStreams bool) error
	GetCapabilityBundle(ctx context.Context, profile string) (*agentdv1.CapabilityBundle, bool, error)
	ListUnackedEventStreams(ctx context.Context, limit int64) ([]UnackedStream, error)
	AdvanceAckedSeq(ctx context.Context, streamID string, ackedSeq uint64) error
	EnqueueTerminal(ctx context.Context, req *agentdv1.CompleteRunRequest) error
	ListPendingTerminals(ctx context.Context, limit int64) ([]*agentdv1.CompleteRunRequest, error)
	ListReadyTerminalAttempts(ctx context.Context, limit int64) ([]TerminalAttempt, error)
	MarkTerminalAcked(ctx context.Context, runID string) error
	IsTerminalAcked(ctx context.Context, runID string) (bool, error)
	RecordTerminalFailure(ctx context.Context, runID, errMsg string, quarantine bool, retryAfter time.Duration) error
}

// IdempotencyStore persists run reservations, command results, and merge receipts.
type IdempotencyStore interface {
	ReserveRunCreation(ctx context.Context, key, fingerprint, runID string) (bool, error)
	GetCommandResult(ctx context.Context, commandID string) (*agentdv1.CommandResult, bool, error)
	SaveCommandResult(ctx context.Context, res *agentdv1.CommandResult, key ...string) error
	GetWorkspaceMergeReceipt(ctx context.Context, key string) (string, *agentdv1.ApplyWorkspaceMergeResponse, error)
	SaveWorkspaceMergeReceipt(ctx context.Context, key, fingerprint string, response *agentdv1.ApplyWorkspaceMergeResponse) error
}

// TurnModelCommandStore is an optional Store capability that atomically stores
// a command receipt and updates InteractionPolicy.turn_model for the run
// stream while preserving all non-model policy fields.
type TurnModelCommandStore interface {
	SaveCommandResultWithTurnModel(ctx context.Context, res *agentdv1.CommandResult, key, streamID string, turnModel *agentdv1.TurnModelOptions) error
}
