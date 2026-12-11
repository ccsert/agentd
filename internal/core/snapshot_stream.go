package core

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"strings"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func equalSnapshotSHA(a, b string) bool { return strings.EqualFold(a, b) }

func (k *Kernel) ExportWorkspaceSnapshot(ctx context.Context, req *pb.ExportWorkspaceSnapshotRequest, emit func(*pb.ExportWorkspaceSnapshotResponse) error) error {
	if (req.GetSnapshotId() == "") == (req.GetRunId() == "") {
		return fmt.Errorf("%w: exactly one of snapshot_id or run_id is required", ErrInvalidSessionRequest)
	}
	guard := k.storagePolicy()
	stage, rec, err := k.prepareSnapshotExport(ctx, req, guard)
	if err != nil {
		return err
	}
	defer stage.close()
	return emitSnapshot(ctx, stage, rec, int(req.GetChunkSize()), emit)
}

func emitSnapshot(ctx context.Context, stage stagedSnapshot, rec spi.WorkspaceSnapshotRecord, chunkSize int, emit func(*pb.ExportWorkspaceSnapshotResponse) error) error {
	if chunkSize <= 0 {
		chunkSize = 64 << 10
	}
	chunkSize = min(chunkSize, 1<<20)
	var offset int64
	for offset < stage.size {
		n := int(min(int64(chunkSize), stage.size-offset))
		data := make([]byte, n)
		if _, err := io.ReadFull(snapshotReader(ctx, stage.file), data); err != nil {
			return err
		}
		chunk := &pb.ExportWorkspaceSnapshotResponse{Data: data, Offset: offset}
		if offset == 0 {
			chunk.Snapshot = snapshotProto(rec)
		}
		if err := emit(chunk); err != nil {
			return err
		}
		offset += int64(n)
	}
	eof := &pb.ExportWorkspaceSnapshotResponse{Offset: offset, Eof: true}
	if offset == 0 {
		eof.Snapshot = snapshotProto(rec)
	}
	return emit(eof)
}

func (k *Kernel) prepareSnapshotExport(ctx context.Context, req *pb.ExportWorkspaceSnapshotRequest, guard *pb.PolicyGuardrails) (stagedSnapshot, spi.WorkspaceSnapshotRecord, error) {
	if snapshotID := req.GetSnapshotId(); snapshotID != "" {
		return k.storage.snapshots.stageStoredExport(ctx, snapshotID, guard)
	}
	runID := req.GetRunId()
	lock := k.runLock(runID)
	lock.Lock()
	defer lock.Unlock()
	provider, run, _, err := k.terminalWorkspace(ctx, runID)
	if err != nil {
		return stagedSnapshot{}, spi.WorkspaceSnapshotRecord{}, err
	}
	snapshots := &k.storage.snapshots
	return snapshots.exportRunArchive(ctx, provider, run, snapshots.effectiveMaxSnapshotBytes(guard, nil), k.workspaceRedactor(runID))
}

func (s *snapshotManager) stageStoredExport(ctx context.Context, snapshotID string, guard *pb.PolicyGuardrails) (stagedSnapshot, spi.WorkspaceSnapshotRecord, error) {
	s.snapshotMu.Lock()
	defer s.snapshotMu.Unlock()
	rec, err := s.inventory.GetWorkspaceSnapshot(ctx, snapshotID)
	if err != nil {
		return stagedSnapshot{}, rec, err
	}
	stage, err := s.openSnapshotArchive(ctx, rec, guard)
	return stage, rec, err
}

const maxSnapshotImports = 16

var snapshotIDPattern = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,128}$`)

type snapshotImport struct {
	file        *os.File
	close       func()
	size        int64
	updatedAt   time.Time
	rec         spi.WorkspaceSnapshotRecord
	driver      string
	expectedSHA string
	ttl         int64
}

func (k *Kernel) ImportWorkspaceSnapshot(ctx context.Context, req *pb.ImportWorkspaceSnapshotRequest) (*pb.ImportWorkspaceSnapshotResponse, error) {
	ctx, done, err := k.beginStartup(ctx)
	if err != nil {
		return nil, err
	}
	defer done()
	return k.storage.snapshots.importChunk(ctx, req, k.storagePolicy)
}

func (s *snapshotManager) importChunk(ctx context.Context, req *pb.ImportWorkspaceSnapshotRequest, currentPolicy func() *pb.PolicyGuardrails) (*pb.ImportWorkspaceSnapshotResponse, error) {
	s.importsMu.Lock()
	defer s.importsMu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	guard := currentPolicy()
	limit := s.effectiveMaxSnapshotBytes(guard, nil)
	uploadID := req.GetUploadId()
	upload := s.imports[uploadID]
	if uploadID == "" {
		if req.GetOffset() != 0 {
			return nil, invalidImport("the first chunk must start at offset zero")
		}
		if int64(len(req.GetData())) > limit {
			return nil, errSnapshotLimit
		}
		var err error
		uploadID, upload, err = s.beginSnapshotImport(req, guard)
		if err != nil {
			return nil, err
		}
	} else if upload == nil {
		return nil, invalidImport("unknown snapshot upload ID")
	}
	if req.GetOffset() != upload.size {
		return nil, invalidImport("chunk offset differs from received size")
	}
	if req.GetSnapshotId() != "" && req.GetSnapshotId() != upload.rec.SnapshotID ||
		req.GetStorageDriver() != "" && req.GetStorageDriver() != upload.driver ||
		req.GetRunId() != "" && req.GetRunId() != upload.rec.RunID ||
		req.GetTtlSeconds() != 0 && req.GetTtlSeconds() != upload.ttl {
		return nil, invalidImport("upload metadata differs from first chunk")
	}
	expected := upload.expectedSHA
	if sha := req.GetExpectedSha256(); sha != "" {
		if !validSnapshotSHA(sha) || expected != "" && !equalSnapshotSHA(expected, sha) {
			return nil, invalidImport("invalid or inconsistent expected SHA-256")
		}
		expected = sha
	}
	if int64(len(req.GetData())) > limit-upload.size {
		return nil, errSnapshotLimit
	}
	if _, err := upload.file.WriteAt(req.GetData(), upload.size); err != nil {
		s.removeSnapshotImport(uploadID, upload)
		return nil, err
	}
	upload.size += int64(len(req.GetData()))
	upload.updatedAt, upload.expectedSHA = time.Now(), expected
	res := &pb.ImportWorkspaceSnapshotResponse{UploadId: uploadID, ReceivedBytes: upload.size}
	if !req.GetFinal() {
		return res, nil
	}
	defer s.removeSnapshotImport(uploadID, upload)
	rec, err := s.finishSnapshotImport(ctx, upload, guard)
	if err != nil {
		return nil, err
	}
	res.Snapshot, res.Completed = snapshotProto(rec), true
	return res, nil
}

func invalidImport(message string) error {
	return fmt.Errorf("%w: %s", ErrInvalidSessionRequest, message)
}

func (s *snapshotManager) beginSnapshotImport(req *pb.ImportWorkspaceSnapshotRequest, guard *pb.PolicyGuardrails) (string, *snapshotImport, error) {
	if len(s.imports) >= maxSnapshotImports {
		return "", nil, fmt.Errorf("%w: too many active snapshot uploads", ErrWorkspacePrecondition)
	}
	id := req.GetSnapshotId()
	if id == "" {
		id = mustUUIDv7()
	} else if !snapshotIDPattern.MatchString(id) {
		return "", nil, invalidImport("invalid snapshot ID")
	}
	if _, err := snapshotExpiry(time.Now(), req.GetTtlSeconds()); err != nil {
		return "", nil, err
	}
	if sha := req.GetExpectedSha256(); sha != "" && !validSnapshotSHA(sha) {
		return "", nil, invalidImport("invalid expected SHA-256")
	}
	driver := req.GetStorageDriver()
	if driver == "" {
		driver = guard.GetDefaultStorageDriver()
	}
	store, err := s.artifactStore(driver)
	if err != nil {
		return "", nil, err
	}
	uploadID := mustUUIDv7()
	file, cleanup, err := s.scratch.stagingFile("import-" + uploadID + ".part")
	if err != nil {
		return "", nil, err
	}
	upload := &snapshotImport{file: file, close: cleanup, updatedAt: time.Now(),
		rec: spi.WorkspaceSnapshotRecord{SnapshotID: id, RunID: req.GetRunId()}, driver: store.Name(),
		expectedSHA: req.GetExpectedSha256(), ttl: req.GetTtlSeconds()}
	if s.imports == nil {
		s.imports = make(map[string]*snapshotImport)
	}
	s.imports[uploadID] = upload
	return uploadID, upload, nil
}

func (s *snapshotManager) removeSnapshotImport(id string, upload *snapshotImport) {
	upload.close()
	delete(s.imports, id)
}

func (s *snapshotManager) finishSnapshotImport(ctx context.Context, upload *snapshotImport, guard *pb.PolicyGuardrails) (spi.WorkspaceSnapshotRecord, error) {
	rec := upload.rec
	if upload.size == 0 {
		return rec, invalidImport("snapshot is empty")
	}
	hash := sha256.New()
	if _, err := io.Copy(hash, snapshotReader(ctx, io.NewSectionReader(upload.file, 0, upload.size))); err != nil {
		return rec, err
	}
	rec.SHA256, rec.SizeBytes, rec.CreatedAt = fmt.Sprintf("%x", hash.Sum(nil)), upload.size, time.Now().UTC()
	if upload.expectedSHA != "" && !equalSnapshotSHA(rec.SHA256, upload.expectedSHA) {
		return rec, invalidImport("snapshot SHA-256 mismatch")
	}
	var err error
	rec.ExpiresAt, err = snapshotExpiry(rec.CreatedAt, upload.ttl)
	if err != nil {
		return rec, err
	}
	s.snapshotMu.Lock()
	defer s.snapshotMu.Unlock()
	if _, err := s.inventory.GetWorkspaceSnapshot(ctx, rec.SnapshotID); !errors.Is(err, spi.ErrWorkspaceSnapshotNotFound) {
		if err == nil {
			err = ErrIdempotencyConflict
		}
		return rec, err
	}
	if rec.RunID != "" {
		rec.SessionID, rec.WorkspaceDriver = s.runIdentity(ctx, rec.RunID)
	}
	return s.saveSnapshot(ctx, rec, io.NewSectionReader(upload.file, 0, upload.size), upload.driver, guard)
}
