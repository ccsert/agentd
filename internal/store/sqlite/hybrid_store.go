package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/store/sqlite/sqlcgen"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	originPrefix        = "RUN_ORIGIN_"
	collaborationPrefix = "COLLABORATION_MODE_"
	localSyncPrefix     = "LOCAL_SYNC_MODE_"
)

func (s *Store) UpsertRunHybridMeta(ctx context.Context, meta spi.RunHybridMeta) error {
	return upsertRunHybridMeta(ctx, s.writeQueries, meta)
}

func upsertRunHybridMeta(ctx context.Context, q *sqlcgen.Queries, meta spi.RunHybridMeta) error {
	if meta.Origin == agentdv1.RunOrigin_RUN_ORIGIN_UNSPECIFIED {
		meta.Origin = agentdv1.RunOrigin_RUN_ORIGIN_LOCAL
	}
	if meta.CollaborationMode == agentdv1.CollaborationMode_COLLABORATION_MODE_UNSPECIFIED {
		meta.CollaborationMode = agentdv1.CollaborationMode_COLLABORATION_MODE_LOCAL_ONLY
	}
	if meta.LocalSyncMode == agentdv1.LocalSyncMode_LOCAL_SYNC_MODE_UNSPECIFIED {
		meta.LocalSyncMode = agentdv1.LocalSyncMode_LOCAL_SYNC_MODE_OFF
	}
	origin, err := hybridEnumValue(meta.Origin.String(), originPrefix)
	if err != nil {
		return err
	}
	collaboration, err := hybridEnumValue(meta.CollaborationMode.String(), collaborationPrefix)
	if err != nil {
		return err
	}
	syncMode, err := hybridEnumValue(meta.LocalSyncMode.String(), localSyncPrefix)
	if err != nil {
		return err
	}
	visibility := meta.AgentVisibility
	if visibility == 0 {
		visibility = agentdv1.AgentVisibility_AGENT_VISIBILITY_OFF
	}
	visibilityValue, err := hybridEnumValue(visibility.String(), "AGENT_VISIBILITY_")
	if err != nil {
		return err
	}
	var workspace []byte
	if meta.WorkspaceSummary != nil {
		workspace, err = proto.Marshal(meta.WorkspaceSummary)
		if err != nil {
			return fmt.Errorf("marshal workspace summary: %w", err)
		}
	}
	var extras []byte
	if len(meta.AppliedSkills) > 0 || meta.StructuredOutput != nil || meta.RecoveryHandoff != nil {
		extras, err = proto.Marshal(&agentdv1.RunSummary{
			AppliedSkills:    meta.AppliedSkills,
			StructuredOutput: meta.StructuredOutput,
			RecoveryHandoff:  meta.RecoveryHandoff,
		})
		if err != nil {
			return fmt.Errorf("marshal run extras: %w", err)
		}
	}
	return q.UpsertRunHybridMeta(ctx, sqlcgen.UpsertRunHybridMetaParams{
		RunID: meta.RunID, WorkspaceGroup: meta.WorkspaceGroup, AgentVisibility: visibilityValue,
		Origin:                origin,
		CollaborationMode:     collaboration,
		LocalSyncMode:         syncMode,
		Model:                 meta.Model,
		WorkspaceSummaryProto: workspace,
		CorrelationRefJson:    marshalRunLabels(meta.CorrelationRef),
		MetadataJson:          marshalRunLabels(meta.Metadata),
		FinalSummary:          meta.FinalSummary,
		UpdatedAt:             time.Now().UTC().Format(time.RFC3339Nano),
		RunExtrasProto:        extras,
	})
}

func (s *Store) GetRunHybridMeta(ctx context.Context, runID string) (spi.RunHybridMeta, bool, error) {
	return getRunHybridMeta(ctx, s.readQueries, runID)
}

func getRunHybridMeta(ctx context.Context, q *sqlcgen.Queries, runID string) (spi.RunHybridMeta, bool, error) {
	row, err := q.GetRunHybridMeta(ctx, runID)
	if errors.Is(err, sql.ErrNoRows) {
		return spi.RunHybridMeta{}, false, nil
	}
	if err != nil {
		return spi.RunHybridMeta{}, false, err
	}
	meta, err := decodeRunHybridMeta(row)
	return meta, err == nil, err
}

func (s *Store) UpdateRunCollaboration(ctx context.Context, runID string, mode agentdv1.CollaborationMode) error {
	collaboration, err := hybridEnumValue(mode.String(), collaborationPrefix)
	if err != nil {
		return err
	}
	changed, err := s.writeQueries.UpdateRunCollaboration(ctx, sqlcgen.UpdateRunCollaborationParams{
		RunID:             runID,
		CollaborationMode: collaboration,
		UpdatedAt:         time.Now().UTC().Format(time.RFC3339Nano),
	})
	return hybridWriteResult(changed, err)
}

func (s *Store) MarkLocalRunSyncAcked(ctx context.Context, runID string, revision int64) error {
	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	q := s.writeQueries.WithTx(tx)
	row, err := q.GetRunHybridMeta(ctx, runID)
	if errors.Is(err, sql.ErrNoRows) {
		return spi.ErrRunHybridMetaNotFound
	}
	if err != nil {
		return err
	}
	changed, err := q.MarkLocalRunSyncAcked(ctx, sqlcgen.MarkLocalRunSyncAckedParams{
		RunID:    runID,
		Revision: revision,
	})
	if err := hybridWriteResult(changed, err); err != nil {
		return err
	}
	if row.AckedSyncRevision == 0 && revision > 0 {
		if err := q.RetryRejectedLocalEventStreamsForRun(ctx, runID); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func hybridWriteResult(changed int64, err error) error {
	if err == nil && changed == 0 {
		return spi.ErrRunHybridMetaNotFound
	}
	return err
}

func (s *Store) DeferLocalRunSync(ctx context.Context, runID string, revision int64, retryAt time.Time) error {
	return s.writeQueries.DeferLocalRunSync(ctx, sqlcgen.DeferLocalRunSyncParams{
		RunID: runID, Revision: revision, RetryAt: retryAt.UTC().Format(time.RFC3339Nano),
	})
}

func (s *Store) ListPendingLocalRunSyncs(ctx context.Context, limit int64) ([]spi.PendingLocalRunSync, error) {
	if limit <= 0 {
		limit = 64
	}
	rows, err := s.readQueries.ListPendingLocalRunSyncs(ctx, limit)
	if err != nil {
		return nil, err
	}
	out := make([]spi.PendingLocalRunSync, 0, len(rows))
	for _, row := range rows {
		meta, err := decodeRunHybridMeta(row.RunHybridMetum)
		if err != nil {
			return nil, err
		}
		var retryAt time.Time
		if row.RunHybridMetum.SyncRetryAt != "" {
			retryAt, err = time.Parse(time.RFC3339Nano, row.RunHybridMetum.SyncRetryAt)
			if err != nil {
				return nil, fmt.Errorf("parse sync retry time: %w", err)
			}
		}
		out = append(out, spi.PendingLocalRunSync{
			RetryAt: retryAt, Failures: row.RunHybridMetum.SyncFailures,
			Run:          summarizeRun(toRunRecord(row.Run), meta, uint64(row.LatestSeq)),
			FinalSummary: meta.FinalSummary,
			SyncRevision: meta.SyncRevision,
		})
	}
	return out, nil
}

func (s *Store) ListUnackedLocalEventStreams(ctx context.Context, limit int64) ([]spi.LocalUnackedStream, error) {
	if limit <= 0 {
		limit = 64
	}
	rows, err := s.readQueries.ListUnackedLocalEventStreams(ctx, limit)
	if err != nil {
		return nil, err
	}
	out := make([]spi.LocalUnackedStream, 0, len(rows))
	for _, row := range rows {
		out = append(out, spi.LocalUnackedStream{
			StreamID: row.StreamID, RunID: row.RunID, SessionID: row.SessionID,
			LatestSeq: uint64(row.LatestSeq), AckedSeq: uint64(row.AckedSeq),
			Terminal: row.State == "succeeded" || row.State == "failed" || row.State == "cancelled",
		})
	}
	return out, nil
}

func (s *Store) RejectLocalEventStream(ctx context.Context, streamID, reason string) (bool, error) {
	n, err := s.writeQueries.RejectLocalEventStream(ctx, sqlcgen.RejectLocalEventStreamParams{
		Reason:   reason,
		StreamID: streamID,
	})
	return n > 0, err
}

func (s *Store) ListRuns(ctx context.Context, filter spi.RunListFilter) ([]*agentdv1.RunSummary, error) {
	if filter.Limit <= 0 {
		filter.Limit = 64
	}
	params := sqlcgen.ListRunsPagedParams{
		WorkspaceGroupFilter: filter.WorkspaceGroup, SessionFilter: filter.SessionID, RowLimit: filter.Limit,
		WorktreeKind:  int64(agentdv1.ManagedArtifactKind_MANAGED_ARTIFACT_KIND_WORKTREE),
		CleanedStatus: int64(agentdv1.ManagedArtifactStatus_MANAGED_ARTIFACT_STATUS_CLEANED),
	}
	if filter.Origin != agentdv1.RunOrigin_RUN_ORIGIN_UNSPECIFIED {
		origin, err := hybridEnumValue(filter.Origin.String(), originPrefix)
		if err != nil {
			return nil, err
		}
		params.OriginFilter = origin
	}
	if filter.After != nil {
		if filter.After.RunID == "" {
			return nil, errors.New("list runs cursor requires a run ID")
		}
		params.CursorRunID = filter.After.RunID
		params.CursorStartedAt = strings.TrimSuffix(filter.After.StartedAt.UTC().Format(time.RFC3339Nano), "Z")
	}
	states := make([]string, 0, len(filter.States))
	for _, state := range filter.States {
		if _, ok := agentdv1.RunState_name[int32(state)]; !ok {
			return nil, fmt.Errorf("invalid run state filter: %d", state)
		}
		states = append(states, stateToString(state))
	}
	encodedStates, err := json.Marshal(states)
	if err != nil {
		return nil, fmt.Errorf("marshal run state filters: %w", err)
	}
	params.StatesJson = string(encodedStates)
	rows, err := s.readQueries.ListRunsPaged(ctx, params)
	if err != nil {
		return nil, err
	}
	out := make([]*agentdv1.RunSummary, 0, len(rows))
	for _, row := range rows {
		meta, err := decodeRunHybridMeta(sqlcgen.RunHybridMetum{
			WorkspaceGroup: row.WorkspaceGroup, AgentVisibility: row.AgentVisibility, RunID: row.Run.RunID, Origin: row.Origin, CollaborationMode: row.CollaborationMode,
			LocalSyncMode: row.LocalSyncMode, Model: row.Model, WorkspaceSummaryProto: row.WorkspaceSummaryProto, RunExtrasProto: row.RunExtrasProto,
			CorrelationRefJson: row.CorrelationRefJson, MetadataJson: row.MetadataJson, UpdatedAt: row.HybridUpdatedAt,
		})
		if err != nil {
			return nil, err
		}
		if meta.WorkspaceSummary != nil {
			meta.WorkspaceSummary.Removed = row.WorkspaceRemoved
		}
		out = append(out, summarizeRun(toRunRecord(row.Run), meta, uint64(row.LatestSeq)))
	}
	return out, nil
}

func decodeRunHybridMeta(row sqlcgen.RunHybridMetum) (spi.RunHybridMeta, error) {
	meta := spi.RunHybridMeta{
		RunID: row.RunID, WorkspaceGroup: row.WorkspaceGroup,
		AgentVisibility:   agentdv1.AgentVisibility(agentdv1.AgentVisibility_value["AGENT_VISIBILITY_"+strings.ToUpper(row.AgentVisibility)]),
		Origin:            agentdv1.RunOrigin(agentdv1.RunOrigin_value[originPrefix+strings.ToUpper(row.Origin)]),
		CollaborationMode: agentdv1.CollaborationMode(agentdv1.CollaborationMode_value[collaborationPrefix+strings.ToUpper(row.CollaborationMode)]),
		LocalSyncMode:     agentdv1.LocalSyncMode(agentdv1.LocalSyncMode_value[localSyncPrefix+strings.ToUpper(row.LocalSyncMode)]),
		Model:             row.Model,
		FinalSummary:      row.FinalSummary,
		SyncRevision:      row.SyncRevision,
		AckedSyncRevision: row.AckedSyncRevision,
	}
	if row.WorkspaceSummaryProto != nil {
		meta.WorkspaceSummary = &agentdv1.WorkspaceSummary{}
		if err := proto.Unmarshal(row.WorkspaceSummaryProto, meta.WorkspaceSummary); err != nil {
			return spi.RunHybridMeta{}, fmt.Errorf("unmarshal workspace summary: %w", err)
		}
	}
	if row.RunExtrasProto != nil {
		extras := &agentdv1.RunSummary{}
		if err := proto.Unmarshal(row.RunExtrasProto, extras); err != nil {
			return spi.RunHybridMeta{}, fmt.Errorf("unmarshal run extras: %w", err)
		}
		meta.AppliedSkills = extras.GetAppliedSkills()
		meta.StructuredOutput = extras.GetStructuredOutput()
		meta.RecoveryHandoff = extras.GetRecoveryHandoff()
	}
	if err := json.Unmarshal([]byte(row.CorrelationRefJson), &meta.CorrelationRef); err != nil {
		return spi.RunHybridMeta{}, fmt.Errorf("unmarshal run correlation ref: %w", err)
	}
	if err := json.Unmarshal([]byte(row.MetadataJson), &meta.Metadata); err != nil {
		return spi.RunHybridMeta{}, fmt.Errorf("unmarshal run metadata: %w", err)
	}
	var err error
	meta.UpdatedAt, err = time.Parse(time.RFC3339Nano, row.UpdatedAt)
	if err != nil {
		return spi.RunHybridMeta{}, fmt.Errorf("parse hybrid metadata update time: %w", err)
	}
	return meta, nil
}

func summarizeRun(rec spi.RunRecord, meta spi.RunHybridMeta, latestSeq uint64) *agentdv1.RunSummary {
	updatedAt := rec.UpdatedAt
	if meta.UpdatedAt.After(updatedAt) {
		updatedAt = meta.UpdatedAt
	}
	summary := &agentdv1.RunSummary{
		RunId: rec.RunID, SessionId: rec.SessionID, RuntimeId: rec.RuntimeID, StreamId: rec.StreamID,
		State: rec.State, CleanupState: rec.CleanupState, NativeSessionHandle: rec.NativeSessionHandle,
		StartedAt: timestamppb.New(rec.StartedAt), UpdatedAt: timestamppb.New(updatedAt), LatestSeq: latestSeq,
		Origin: meta.Origin, CollaborationMode: meta.CollaborationMode, LocalSyncMode: meta.LocalSyncMode,
		WorkspaceGroup: meta.WorkspaceGroup, AgentVisibility: meta.AgentVisibility, Model: meta.Model, WorkspaceSummary: meta.WorkspaceSummary, CorrelationRef: meta.CorrelationRef, Metadata: meta.Metadata,
		AppliedSkills: meta.AppliedSkills, StructuredOutput: meta.StructuredOutput, RecoveryHandoff: meta.RecoveryHandoff,
	}
	if rec.CompletedAt != nil {
		summary.CompletedAt = timestamppb.New(*rec.CompletedAt)
	}
	return summary
}

func hybridEnumValue(name, prefix string) (string, error) {
	value, ok := strings.CutPrefix(name, prefix)
	if !ok || value == "UNSPECIFIED" {
		return "", fmt.Errorf("invalid hybrid enum %s: %s", prefix, name)
	}
	return strings.ToLower(value), nil
}

func marshalRunLabels(labels map[string]string) string {
	if len(labels) == 0 {
		return "{}"
	}
	// A map of strings always has a JSON representation.
	raw, _ := json.Marshal(labels)
	return string(raw)
}

func (s *Store) ListRunsByWorkspaceGroup(ctx context.Context, group, excludeRunID string, limit int64, cursor ...string) ([]*agentdv1.SiblingRunInfo, error) {
	if limit <= 0 {
		limit = 50
	}
	var after string
	if len(cursor) > 0 {
		after = cursor[0]
	}
	rows, err := s.readQueries.ListRunsByWorkspaceGroup(ctx, sqlcgen.ListRunsByWorkspaceGroupParams{
		WorkspaceGroup: group, ExcludedRunID: excludeRunID, RowLimit: min(limit, 257), AfterRunID: after,
	})
	if err != nil {
		return nil, err
	}
	siblings := make([]*agentdv1.SiblingRunInfo, 0, len(rows))
	for _, row := range rows {
		meta, err := decodeRunHybridMeta(row.RunHybridMetum)
		if err != nil {
			return nil, err
		}
		run := summarizeRun(toRunRecord(row.Run), meta, 0)
		workspace := meta.WorkspaceSummary
		siblings = append(siblings, &agentdv1.SiblingRunInfo{
			RunId: run.RunId, SessionId: run.SessionId, RuntimeId: run.RuntimeId, State: run.State,
			CollaborationMode: run.CollaborationMode, Branch: workspace.GetCheckoutBranch(), BaseSha: workspace.GetBaseSha(),
			HeadSha: workspace.GetHeadSha(), ShadowGit: workspace.GetShadowGit(), FinalSummary: meta.FinalSummary,
			StartedAt: run.StartedAt, UpdatedAt: run.UpdatedAt, CompletedAt: run.CompletedAt, Metadata: meta.Metadata,
		})
	}
	return siblings, nil
}
