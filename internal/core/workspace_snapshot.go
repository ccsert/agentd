package core

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// snapshotManager owns snapshot transfers, staged imports, and blob reconciliation.
type snapshotManager struct {
	inventory               spi.ArtifactInventoryStore
	stores                  *spi.ArtifactStoreRegistry
	workspaces              *spi.WorkspaceRegistry
	scratch                 *scratchSpace
	runIdentity             func(context.Context, string) (sessionID, workspaceDriver string)
	checkRestoreDestination func(context.Context, string) error

	artifactsDir          string
	worktreesDir          string
	allowedWorkspaceRoots []string
	allowedHosts          []string
	maxBytes              int64

	snapshotMu sync.Mutex
	importsMu  sync.Mutex
	imports    map[string]*snapshotImport
}

func snapshotKey(id string) string { return snapshotPrefix + id + ".tar.gz" }

func (k *Kernel) terminalWorkspace(ctx context.Context, runID string) (spi.WorkspaceProvider, spi.RunRecord, spi.RunHybridMeta, error) {
	if strings.TrimSpace(runID) == "" {
		return nil, spi.RunRecord{}, spi.RunHybridMeta{}, fmt.Errorf("%w: run_id is required", ErrInvalidSessionRequest)
	}
	activeError := fmt.Errorf("%w: run is active", ErrWorkspacePrecondition)
	if k.activeRun(runID) != nil {
		return nil, spi.RunRecord{}, spi.RunHybridMeta{}, activeError
	}
	provider, run, meta, err := k.resolveRunWorkspace(ctx, runID)
	if run.RunID != "" && !runtimeTerminalState(run.State) {
		return nil, run, meta, activeError
	}
	return provider, run, meta, err
}

func (k *Kernel) snapshotRunIdentity(ctx context.Context, runID string) (sessionID, workspaceDriver string) {
	_, run, meta, err := k.resolveRunWorkspace(ctx, runID)
	if err != nil {
		return "", ""
	}
	return run.SessionID, meta.WorkspaceSummary.GetDriver()
}

func (k *Kernel) CreateWorkspaceSnapshot(ctx context.Context, req *pb.CreateWorkspaceSnapshotRequest) (*pb.CreateWorkspaceSnapshotResponse, error) {
	lock := k.runLock(req.GetRunId())
	lock.Lock()
	defer lock.Unlock()
	provider, run, _, err := k.terminalWorkspace(ctx, req.GetRunId())
	if err != nil {
		return nil, err
	}
	rec, err := k.storage.snapshots.createSnapshot(ctx, provider, run, req, k.storagePolicy(), k.workspaceRedactor(run.RunID))
	if err != nil {
		return nil, err
	}
	return &pb.CreateWorkspaceSnapshotResponse{Snapshot: snapshotProto(rec)}, nil
}

func (s *snapshotManager) createSnapshot(ctx context.Context, provider spi.WorkspaceProvider, run spi.RunRecord, req *pb.CreateWorkspaceSnapshotRequest, guard *pb.PolicyGuardrails, r *Redactor) (spi.WorkspaceSnapshotRecord, error) {
	target := req.GetTransfer()
	registerTransferSecrets(r, target)
	if target.GetMaxBytes() < 0 {
		return spi.WorkspaceSnapshotRecord{}, fmt.Errorf("%w: max_bytes must be nonnegative", ErrInvalidSessionRequest)
	}
	when := time.Now().UTC()
	expiration, err := snapshotExpiry(when, req.GetTtlSeconds())
	if err != nil {
		return spi.WorkspaceSnapshotRecord{}, err
	}
	stage, rec, err := s.exportRunArchive(ctx, provider, run, s.effectiveMaxSnapshotBytes(guard, target), r)
	if err != nil {
		return rec, err
	}
	defer stage.close()
	rec.CreatedAt, rec.ExpiresAt = when, expiration
	if target.GetUploadUrl() != "" {
		if expected := target.GetExpectedSha256(); expected != "" && !equalSnapshotSHA(expected, stage.sha) {
			return rec, fmt.Errorf("%w: snapshot SHA-256 differs from expected value", ErrWorkspacePrecondition)
		}
		rec.ArtifactURI, err = s.uploadSnapshot(ctx, stage, target, guard, r)
		if err != nil {
			return rec, err
		}
		rec.StorageDriver = presignedStorageDriver
		err = s.inventory.UpsertWorkspaceSnapshot(ctx, rec)
		return rec, err
	}
	s.snapshotMu.Lock()
	defer s.snapshotMu.Unlock()
	return s.saveSnapshot(ctx, rec, stage.file, req.GetStorageDriver(), guard)
}

func snapshotExpiry(now time.Time, seconds int64) (*time.Time, error) {
	if seconds < 0 || seconds > time.Date(9999, 12, 31, 23, 59, 59, 0, time.UTC).Unix()-now.Unix() {
		return nil, fmt.Errorf("%w: ttl_seconds is outside its supported range", ErrInvalidSessionRequest)
	}
	if seconds == 0 {
		return nil, nil
	}
	expiry := time.Unix(now.Unix()+seconds, int64(now.Nanosecond())).UTC()
	return &expiry, nil
}

type boundedSnapshotWriter struct {
	writer   io.Writer
	size     int64
	limit    int64
	exceeded bool
}

func (w *boundedSnapshotWriter) Write(p []byte) (int, error) {
	if int64(len(p)) > w.limit-w.size {
		w.exceeded = true
		return 0, errSnapshotLimit
	}
	n, err := w.writer.Write(p)
	w.size += int64(n)
	return n, err
}

func (s *snapshotManager) exportRunArchive(ctx context.Context, provider spi.WorkspaceProvider, run spi.RunRecord, limit int64, r *Redactor) (stagedSnapshot, spi.WorkspaceSnapshotRecord, error) {
	snapshotter, ok := provider.(spi.WorkspaceSnapshottable)
	if !ok {
		return stagedSnapshot{}, spi.WorkspaceSnapshotRecord{}, unsupportedSessionOption("workspace provider does not support snapshots")
	}
	f, cleanup, err := s.scratch.stagingFile("snapshot-*")
	if err != nil {
		return stagedSnapshot{}, spi.WorkspaceSnapshotRecord{}, err
	}
	hash := sha256.New()
	output := &boundedSnapshotWriter{writer: io.MultiWriter(f, hash), limit: limit}
	s.scratch.mu.Lock()
	manifest, err := snapshotter.ExportSnapshot(ctx, run.Workdir, output)
	s.scratch.mu.Unlock()
	if output.exceeded {
		err = errSnapshotLimit
	}
	if err == nil && output.size == 0 {
		err = errors.New("workspace provider returned an empty snapshot")
	}
	if err == nil {
		_, err = f.Seek(0, io.SeekStart)
	}
	if err != nil {
		cleanup()
		return stagedSnapshot{}, spi.WorkspaceSnapshotRecord{}, scrubAgentOpenError(r, err)
	}
	stage := stagedSnapshot{file: f, size: output.size, sha: fmt.Sprintf("%x", hash.Sum(nil)), close: cleanup}
	return stage, spi.WorkspaceSnapshotRecord{
		SnapshotID: mustUUIDv7(), RunID: run.RunID, SessionID: run.SessionID,
		WorkspaceDriver: provider.Name(), SHA256: stage.sha, SizeBytes: stage.size, CreatedAt: time.Now().UTC(),
		BaseSHA: scrub(r, manifest.BaseSHA), HeadSHA: scrub(r, manifest.HeadSHA), Branch: scrub(r, manifest.Branch),
		ShadowGit: manifest.ShadowGit, HasUncommitted: manifest.HasUncommitted, Metadata: scrubLabels(r, manifest.Metadata, false),
	}, nil
}

// saveSnapshot is called with snapshotMu held. The ID must be unused.
func (s *snapshotManager) saveSnapshot(ctx context.Context, rec spi.WorkspaceSnapshotRecord, reader io.Reader, driver string, guard *pb.PolicyGuardrails) (spi.WorkspaceSnapshotRecord, error) {
	if driver == "" {
		driver = guard.GetDefaultStorageDriver()
	}
	store, err := s.artifactStore(driver)
	if err != nil {
		return rec, err
	}
	ref, err := store.Put(ctx, snapshotKey(rec.SnapshotID), reader, spi.ArtifactMeta{
		ContentType: "application/gzip", SizeBytes: rec.SizeBytes, SHA256: rec.SHA256,
	})
	if err != nil {
		return rec, err
	}
	rec.StorageDriver, rec.ArtifactKey, rec.ArtifactURI = store.Name(), snapshotKey(rec.SnapshotID), ref.URI
	if err := s.inventory.UpsertWorkspaceSnapshot(ctx, rec); err != nil {
		rollback, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		return rec, errors.Join(err, store.Delete(rollback, snapshotArtifactRef(rec)))
	}
	artifact := spi.ManagedArtifactRecord{
		ArtifactID: rec.SnapshotID, Kind: artifactSnapshot, Status: artifactRetained,
		RunID: rec.RunID, SessionID: rec.SessionID, Driver: rec.StorageDriver, Path: rec.ArtifactURI,
		SizeBytes: rec.SizeBytes, SHA256: rec.SHA256, Managed: true, ExistsOnDisk: true, CreatedAt: rec.CreatedAt,
	}
	if inventoryDiskPath(artifact, s.artifactsDir) != "" {
		if err := s.inventory.UpsertManagedArtifact(ctx, artifact); err != nil {
			slog.Warn("could not record snapshot in managed artifact inventory")
		}
	}
	return rec, nil
}

func snapshotArtifactRef(rec spi.WorkspaceSnapshotRecord) spi.ArtifactRef {
	return spi.ArtifactRef{Driver: rec.StorageDriver, URI: rec.ArtifactURI, Key: rec.ArtifactKey, SizeBytes: rec.SizeBytes, SHA256: rec.SHA256}
}

func snapshotProto(rec spi.WorkspaceSnapshotRecord) *pb.WorkspaceSnapshotRef {
	ref := &pb.WorkspaceSnapshotRef{
		SnapshotId: rec.SnapshotID, RunId: rec.RunID, SessionId: rec.SessionID, WorkspaceDriver: rec.WorkspaceDriver,
		StorageDriver: rec.StorageDriver, ArtifactUri: rec.ArtifactURI, Sha256: rec.SHA256, SizeBytes: rec.SizeBytes,
		BaseSha: rec.BaseSHA, HeadSha: rec.HeadSHA, Branch: rec.Branch, ShadowGit: rec.ShadowGit, HasUncommitted: rec.HasUncommitted,
	}
	if !rec.CreatedAt.IsZero() {
		ref.CreatedAt = timestamppb.New(rec.CreatedAt)
	}
	if rec.ExpiresAt != nil {
		ref.ExpiresAt = timestamppb.New(*rec.ExpiresAt)
	}
	return ref
}

func (k *Kernel) ListWorkspaceSnapshots(ctx context.Context, req *pb.ListWorkspaceSnapshotsRequest) (*pb.ListWorkspaceSnapshotsResponse, error) {
	return k.storage.snapshots.list(ctx, req)
}

func (s *snapshotManager) list(ctx context.Context, req *pb.ListWorkspaceSnapshotsRequest) (*pb.ListWorkspaceSnapshotsResponse, error) {
	recs, err := s.inventory.ListWorkspaceSnapshots(ctx, req.GetRunId(), artifactLimit(req.GetLimit()))
	if err != nil {
		return nil, err
	}
	res := &pb.ListWorkspaceSnapshotsResponse{Snapshots: make([]*pb.WorkspaceSnapshotRef, 0, len(recs))}
	for _, rec := range recs {
		res.Snapshots = append(res.Snapshots, snapshotProto(rec))
	}
	return res, nil
}

func (s *snapshotManager) openSnapshotArchive(ctx context.Context, rec spi.WorkspaceSnapshotRecord, guard *pb.PolicyGuardrails) (stagedSnapshot, error) {
	if rec.StorageDriver == presignedStorageDriver {
		return stagedSnapshot{}, fmt.Errorf("%w: external snapshot requires a download URL", ErrWorkspacePrecondition)
	}
	if !validSnapshotSHA(rec.SHA256) {
		return stagedSnapshot{}, fmt.Errorf("%w: stored snapshot has no valid SHA-256", ErrWorkspacePrecondition)
	}
	store, err := s.artifactStore(rec.StorageDriver)
	if err != nil {
		return stagedSnapshot{}, err
	}
	r, _, err := store.Get(ctx, snapshotArtifactRef(rec))
	if err != nil {
		return stagedSnapshot{}, err
	}
	defer r.Close()
	return s.stageSnapshotReader(ctx, r, s.effectiveMaxSnapshotBytes(guard, nil), rec.SHA256)
}

func (s *snapshotManager) restoreDestination(path string) (string, error) {
	if path == "" {
		if s.worktreesDir == "" {
			return "", fmt.Errorf("%w: destination_path is required", ErrInvalidSessionRequest)
		}
		path = filepath.Join(s.worktreesDir, "restore-"+mustUUIDv7())
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	dst, err := resolveRestorePath(abs)
	if err != nil {
		return "", err
	}
	if err := checkEmptyRestorePath(dst); err != nil {
		return "", err
	}
	if len(s.allowedWorkspaceRoots) == 0 {
		return dst, nil
	}
	roots := append([]string{s.worktreesDir}, s.allowedWorkspaceRoots...)
	for _, root := range roots {
		if root != "" {
			if canonical := artifactPathKey(root); canonical != dst && pathWithin(canonical, dst) {
				return dst, nil
			}
		}
	}
	return "", policyRejected("restore destination is outside the allowed workspace roots")
}

func checkEmptyRestorePath(path string) error {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err == nil && info.IsDir() {
		dir, err := os.Open(path)
		if err != nil {
			return err
		}
		defer dir.Close()
		if _, err := dir.Readdirnames(1); errors.Is(err, io.EOF) {
			return nil
		}
	}
	return fmt.Errorf("%w: restore destination must be absent or empty", ErrWorkspacePrecondition)
}

func resolveRestorePath(path string) (string, error) {
	resolved, err := filepath.EvalSymlinks(path)
	if err == nil || !errors.Is(err, os.ErrNotExist) || filepath.Dir(path) == path {
		return resolved, err
	}
	// Do not restore through a dangling symlins.
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		return "", fmt.Errorf("%w: invalid restore destination", ErrWorkspacePrecondition)
	}
	parent, err := resolveRestorePath(filepath.Dir(path))
	if err != nil {
		return "", err
	}
	return filepath.Join(parent, filepath.Base(path)), nil
}
