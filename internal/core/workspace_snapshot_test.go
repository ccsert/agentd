package core_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/storage/localfs"
	"agentd.dev/agentd/internal/store/sqlite"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

const snapshotPayload = "workspace contents"
const sourceRunID = "snapshot-source"
const succeededState = pb.RunState_RUN_STATE_SUCCEEDED

type snapshotWorkspace struct {
	runCleanupWorkspace
	exportErr error
}

func (w *snapshotWorkspace) Prepare(ctx context.Context, id string, ws *pb.WorkspaceSpec) (spi.PreparedWorkspace, error) {
	if ws.GetReuseExistingWorktree() {
		path := ws.GetWorktreePath()
		_, err := os.Stat(filepath.Join(path, "content"))
		return spi.PreparedWorkspace{Path: path}, err
	}
	return w.runCleanupWorkspace.Prepare(ctx, id, ws)
}

func (w *snapshotWorkspace) ExportSnapshot(_ context.Context, path string, dst io.Writer) (spi.SnapshotManifest, error) {
	if w.exportErr != nil {
		return spi.SnapshotManifest{}, w.exportErr
	}
	data, err := os.ReadFile(filepath.Join(path, "content"))
	if err != nil {
		return spi.SnapshotManifest{}, err
	}
	_, err = dst.Write(data)
	return spi.SnapshotManifest{Branch: "topic", BaseSHA: "base", HeadSHA: "head", HasUncommitted: true}, err
}

func (w *snapshotWorkspace) RestoreSnapshot(_ context.Context, path string, src io.Reader, manifest spi.SnapshotManifest, opt spi.SnapshotRestoreOptions) (spi.PreparedWorkspace, error) {
	data, err := io.ReadAll(src)
	if err != nil {
		return spi.PreparedWorkspace{}, err
	}
	if err := os.MkdirAll(path, 0o700); err != nil {
		return spi.PreparedWorkspace{}, err
	}
	err = os.WriteFile(filepath.Join(path, "content"), data, 0o600)
	return spi.PreparedWorkspace{Path: path, ManagedWT: true, BaseSHA: manifest.BaseSHA, Branch: opt.Branch}, err
}

func snapshotFixture(t *testing.T, driver *hybridDriver) (*core.Kernel, *sqlite.Store, *snapshotWorkspace, core.StorageConfig) {
	t.Helper()
	root := t.TempDir()
	st := openRecoveryStore(t, filepath.Join(root, "state.db"))
	k := newHybridKernel(t, st, nil, driver)
	dir := filepath.Join(root, "custom-worktree")
	writeSnapshotFixture(t, dir, snapshotPayload)
	artifacts := filepath.Join(root, "artifacts")
	store := localfs.New(artifacts)
	stores := spi.NewArtifactStoreRegistry(store.Name())
	stores.MustRegister(store)
	cfg := core.StorageConfig{
		Stores: stores, ScratchDir: filepath.Join(root, "scratch"),
		ArtifactsDir: artifacts, WorktreesDir: filepath.Join(root, "worktrees"),
	}
	k.WithStorage(cfg)
	w := &snapshotWorkspace{runCleanupWorkspace: runCleanupWorkspace{hybridWorkspace: hybridWorkspace{mode: docker}, path: dir}}
	k.Workspaces().MustRegister(w)
	ctx := t.Context()
	if err := st.CreateEventStream(ctx, "source-stream", "", sourceRunID, "snapshot-session"); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	if err := st.UpsertRun(ctx, spi.RunRecord{
		RunID: sourceRunID, SessionID: "snapshot-session", StreamID: "source-stream", Workdir: dir,
		State: succeededState, StartedAt: now, UpdatedAt: now, CompletedAt: &now,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.UpsertRunHybridMeta(ctx, spi.RunHybridMeta{RunID: sourceRunID, WorkspaceSummary: &pb.WorkspaceSummary{
		Mode: w.Mode(), Driver: w.Name(), ManagedWorktree: true,
	}}); err != nil {
		t.Fatal(err)
	}
	return k, st, w, cfg
}

func writeSnapshotFixture(t *testing.T, dir, content string) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "content"), []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func assertSnapshotContents(t *testing.T, path, want string) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(path, "content"))
	if err != nil || string(data) != want {
		t.Fatalf("content of %s = %q, %v", path, data, err)
	}
}

func TestSnapshotBeforeExplicitCleanupAndRestore(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprintf("exportFails=%t", fail), func(t *testing.T) {
			k, _, w, _ := snapshotFixture(t, &hybridDriver{})
			if fail {
				w.exportErr = errors.New("snapshot failed")
			}
			res, err := k.CleanupRunWorkspace(t.Context(), &pb.CleanupRunWorkspaceRequest{RunId: sourceRunID, SnapshotBeforeCleanup: true})
			if fail {
				if !errors.Is(err, w.exportErr) || len(w.calls) != 0 {
					t.Fatalf("cleanup proceeded after failed snapshot: %v, %v", res, err)
				}
				assertSnapshotContents(t, w.path, snapshotPayload)
				return
			}
			if err != nil || !res.GetCleaned() || res.GetSnapshot().GetSha256() != fmt.Sprintf("%x", sha256.Sum256([]byte(snapshotPayload))) {
				t.Fatalf("cleanup: %v, %v", res, err)
			}
			if _, err := os.Stat(w.path); !os.IsNotExist(err) {
				t.Fatalf("worktree remains after cleanup: %v", err)
			}
			restored, err := k.RestoreWorkspaceSnapshot(t.Context(), &pb.RestoreWorkspaceSnapshotRequest{
				SnapshotId: res.GetSnapshot().GetSnapshotId(), Branch: "restored",
			})
			if err != nil || !restored.GetWorkspaceSummary().GetManagedWorktree() || restored.GetWorkspaceSummary().GetBaseSha() != "base" {
				t.Fatalf("restore: %v, %v", restored, err)
			}
			assertSnapshotContents(t, restored.GetResolvedWorkdir(), snapshotPayload)
		})
	}
}

func TestStartRunRestoresAndSnapshotsBeforeTerminalCleanup(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprintf("exportFails=%t", fail), func(t *testing.T) {
			var opened spi.OpenRequest
			var session *hybridSession
			k, _, w, cfg := snapshotFixture(t, &hybridDriver{open: func(req spi.OpenRequest, s *hybridSession) {
				opened, session = req, s
			}})
			snapshot, err := k.CreateWorkspaceSnapshot(t.Context(), &pb.CreateWorkspaceSnapshotRequest{RunId: sourceRunID})
			if err != nil {
				t.Fatal(err)
			}
			if fail {
				w.exportErr = errors.New("cannot snapshot on termination")
			}
			dst := filepath.Join(cfg.WorktreesDir, "restored-run")
			run, err := k.StartRun(t.Context(), &pb.RunSpec{RuntimeId: "fake",
				Skills: []*pb.SkillSpec{{Name: "fixture", Content: "# Test"}},
				Workspace: &pb.WorkspaceSpec{
					RestoreSnapshotId: snapshot.GetSnapshot().GetSnapshotId(), WorktreePath: dst,
					SnapshotBeforeCleanup: true, CleanupPolicy: pb.WorktreeCleanupPolicy_WORKTREE_CLEANUP_POLICY_ALWAYS,
				},
			}, 0)
			canonical, _ := filepath.EvalSymlinks(dst)
			if err != nil || opened.ResolvedWorkdir != canonical || opened.ScratchDir != cfg.ScratchDir || !opened.Spec.GetWorkspace().GetReuseExistingWorktree() {
				t.Fatalf("start from snapshot: %v / %v, workdir %q / %q, scratch %q", run, err, opened.ResolvedWorkdir, canonical, opened.ScratchDir)
			}
			assertSnapshotContents(t, dst, snapshotPayload)
			artifacts, err := k.ListManagedArtifacts(t.Context(), &pb.ListManagedArtifactsRequest{RunId: &run.RunId})
			if err != nil || len(artifacts.GetArtifacts()) != 2 {
				t.Fatalf("active inventory: %v, %v", artifacts, err)
			}
			for _, artifact := range artifacts.GetArtifacts() {
				if artifact.GetStatus() != pb.ManagedArtifactStatus_MANAGED_ARTIFACT_STATUS_ACTIVE {
					t.Fatalf("artifact did not enter active status: %v", artifact)
				}
				if artifact.GetKind() == pb.ManagedArtifactKind_MANAGED_ARTIFACT_KIND_WORKTREE && artifact.GetMetadata()["snapshot_before_cleanup"] != "true" {
					t.Fatalf("snapshot protection missing from worktree inventory: %v", artifact)
				}
			}
			_, err = k.CreateWorkspaceSnapshot(t.Context(), &pb.CreateWorkspaceSnapshotRequest{RunId: run.GetRunId()})
			if !errors.Is(err, core.ErrWorkspacePrecondition) {
				t.Fatalf("snapshot of active run: %v", err)
			}
			finishCleanupTestRun(t, k, session, run, succeededState)
			snapshots, err := k.ListWorkspaceSnapshots(t.Context(), &pb.ListWorkspaceSnapshotsRequest{RunId: run.GetRunId()})
			if err != nil || (len(snapshots.GetSnapshots()) == 0) != fail {
				t.Fatalf("terminal snapshots: %v, %v", snapshots, err)
			}
			if _, err := os.Stat(opened.Skills.RootDir); !os.IsNotExist(err) {
				t.Fatalf("skill root remains: %v", err)
			}
			if fail {
				assertSnapshotContents(t, dst, snapshotPayload)
			} else if _, err := os.Stat(dst); !os.IsNotExist(err) {
				t.Fatalf("worktree remains after successful snapshot: %v", err)
			}
			artifacts, err = k.ListManagedArtifacts(t.Context(), &pb.ListManagedArtifactsRequest{RunId: &run.RunId, IncludeCleaned: true})
			if err != nil {
				t.Fatal(err)
			}
			for _, a := range artifacts.GetArtifacts() {
				if a.GetKind() == pb.ManagedArtifactKind_MANAGED_ARTIFACT_KIND_SKILL_PROJECTION ||
					a.GetKind() == pb.ManagedArtifactKind_MANAGED_ARTIFACT_KIND_WORKTREE && !fail {
					if a.GetCleanedAt() == nil || a.GetExistsOnDisk() {
						t.Fatalf("cleanup inventory: %v", a)
					}
				}
			}
		})
	}
}

func TestPresignedSnapshotTransfer(t *testing.T) {
	k, st, _, cfg := snapshotFixture(t, &hybridDriver{})
	const signature = "sample-private-snapshot-signature"
	const header = "sample-private-token"
	var hits atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if r.URL.Path == "/redirect" {
			http.Redirect(w, r, "/file", http.StatusTemporaryRedirect)
			return
		}
		if r.Method == http.MethodPut {
			body, err := io.ReadAll(r.Body)
			if err != nil || string(body) != snapshotPayload || r.Header.Get("X-Test-Signing-Token") != header {
				t.Errorf("unexpected upload data: size %d, err %v", len(body), err)
			}
			w.WriteHeader(http.StatusCreated)
			return
		}
		_, _ = io.WriteString(w, snapshotPayload)
	}))
	defer server.Close()
	u, err := url.Parse(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	sha := fmt.Sprintf("%x", sha256.Sum256([]byte(snapshotPayload)))
	restore := func(raw, expected string, maxBytes int64) (*pb.RestoreWorkspaceSnapshotResponse, error) {
		return k.RestoreWorkspaceSnapshot(t.Context(), &pb.RestoreWorkspaceSnapshotRequest{
			WorkspaceDriver: "run-cleanup-workspace",
			Transfer:        &pb.ArtifactTransferTarget{DownloadUrl: raw, ExpectedSha256: expected, MaxBytes: maxBytes},
		})
	}
	_, err = restore(server.URL+"/file", sha, 0)
	requirePolicyRejected(t, err)
	applyArtifactHosts := func(version string, hosts ...string) {
		t.Helper()
		if err := k.ApplyCapabilityBundle(t.Context(), &pb.CapabilityBundle{BundleVersion: version,
			Policy: &pb.PolicyGuardrails{AllowedArtifactHosts: hosts}}); err != nil {
			t.Fatal(err)
		}
	}
	applyArtifactHosts("platform-only", u.Host)
	_, err = restore(server.URL+"/file", sha, 0)
	requirePolicyRejected(t, err)
	_, err = k.CreateWorkspaceSnapshot(t.Context(), &pb.CreateWorkspaceSnapshotRequest{RunId: sourceRunID,
		Transfer: &pb.ArtifactTransferTarget{UploadUrl: server.URL + "/file", LogicalUri: "s3://bucket/key"}})
	requirePolicyRejected(t, err)
	applyArtifactHosts("clear-platform")
	cfg.AllowedArtifactHosts = []string{"unrelated.test", "example.test"}
	k.WithStorage(cfg)
	_, err = restore(server.URL+"/file", sha, 0)
	requirePolicyRejected(t, err)
	_, err = restore("http://example.test/file", sha, 0)
	requirePolicyRejected(t, err)
	cfg.AllowedArtifactHosts = []string{u.Host}
	k.WithStorage(cfg)
	_, err = restore(strings.Replace(server.URL, "://", "://user:password@", 1)+"/file", sha, 0)
	requirePolicyRejected(t, err)
	_, err = restore(server.URL+"/file", "", 0)
	requirePolicyRejected(t, err)
	if hits.Load() != 0 {
		t.Fatalf("invalid transfer reached server %d times", hits.Load())
	}
	_, err = restore(server.URL+"/redirect", sha, 0)
	requirePolicyRejected(t, err)
	if hits.Load() != 1 {
		t.Fatalf("unexpected redirect follow: %d requests", hits.Load())
	}
	_, err = restore(server.URL+"/file", strings.Repeat("0", 64), 0)
	if !errors.Is(err, core.ErrWorkspacePrecondition) {
		t.Fatalf("digest mismatch: %v", err)
	}
	_, err = restore(server.URL+"/file", sha, 2)
	if !errors.Is(err, core.ErrInvalidSessionRequest) {
		t.Fatalf("oversize download: %v", err)
	}
	restored, err := restore(server.URL+"/file?signature="+signature+"#secret", sha, 0)
	if err != nil || restored.GetSnapshot().GetArtifactUri() != server.URL+"/file" {
		t.Fatalf("presigned restore: %v, %v", restored, err)
	}
	assertSnapshotContents(t, restored.GetResolvedWorkdir(), snapshotPayload)

	upload, err := k.CreateWorkspaceSnapshot(t.Context(), &pb.CreateWorkspaceSnapshotRequest{RunId: sourceRunID,
		Transfer: &pb.ArtifactTransferTarget{UploadUrl: server.URL + "/file?signature=" + signature,
			LogicalUri: "s3://bucket/key?signature=" + signature + "#hidden",
			Headers:    map[string]string{"X-Test-Signing-Token": header}},
	})
	if err != nil || upload.GetSnapshot().GetStorageDriver() != "presigned_http" || upload.GetSnapshot().GetArtifactUri() != "s3://bucket/key" {
		t.Fatalf("presigned upload: %v, %v", upload, err)
	}
	row, err := st.GetWorkspaceSnapshot(t.Context(), upload.GetSnapshot().GetSnapshotId())
	if err != nil || row.ArtifactURI != "s3://bucket/key" {
		t.Fatalf("snapshot row: %v, %v", row, err)
	}
	// Read the live WAL before the SQLite fixture closes and checkpoints.
	dbPath := filepath.Join(filepath.Dir(cfg.ScratchDir), "state.db")
	for _, path := range []string{dbPath, dbPath + "-wal"} {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(data, []byte(signature)) || bytes.Contains(data, []byte(header)) {
			t.Fatalf("transfer credentials reached %s", filepath.Base(path))
		}
	}
	applyArtifactHosts("restrict-transfers", "different.test")
	_, err = restore(server.URL+"/file", sha, 0)
	requirePolicyRejected(t, err)
	applyArtifactHosts("shared-host", u.Hostname(), "different.test")
	if _, err := restore(server.URL+"/file", sha, 0); err != nil {
		t.Fatalf("host allowed by both policies: %v", err)
	}
	cfg.AllowedArtifactHosts = []string{"unrelated.test"}
	k.WithStorage(cfg)
	_, err = restore(server.URL+"/file", sha, 0)
	requirePolicyRejected(t, err)
}

func TestSnapshotImportAndExport(t *testing.T) {
	k, _, _, cfg := snapshotFixture(t, &hybridDriver{})
	ctx := t.Context()
	sha := fmt.Sprintf("%x", sha256.Sum256([]byte(snapshotPayload)))
	single, err := k.ImportWorkspaceSnapshot(ctx, &pb.ImportWorkspaceSnapshotRequest{
		SnapshotId: "single", Data: []byte(snapshotPayload), Final: true, ExpectedSha256: sha,
	})
	if err != nil || !single.GetCompleted() || single.GetSnapshot().GetSha256() != sha {
		t.Fatalf("single import: %v, %v", single, err)
	}
	first, err := k.ImportWorkspaceSnapshot(ctx, &pb.ImportWorkspaceSnapshotRequest{Data: []byte(snapshotPayload[:3])})
	if err != nil || first.GetCompleted() || first.GetReceivedBytes() != 3 {
		t.Fatalf("first chunk: %v, %v", first, err)
	}
	_, err = k.ImportWorkspaceSnapshot(ctx, &pb.ImportWorkspaceSnapshotRequest{UploadId: first.GetUploadId(), Offset: 1, Data: []byte("wrong")})
	if !errors.Is(err, core.ErrInvalidSessionRequest) {
		t.Fatalf("invalid offset: %v", err)
	}
	last, err := k.ImportWorkspaceSnapshot(ctx, &pb.ImportWorkspaceSnapshotRequest{
		UploadId: first.GetUploadId(), Offset: 3, Data: []byte(snapshotPayload[3:]), Final: true, ExpectedSha256: sha,
	})
	if err != nil || !last.GetCompleted() || last.GetSnapshot().GetSha256() != sha {
		t.Fatalf("last chunk: %v, %v", last, err)
	}
	for _, req := range []*pb.ExportWorkspaceSnapshotRequest{
		{SnapshotId: single.GetSnapshot().GetSnapshotId(), ChunkSize: 3},
		{SnapshotId: last.GetSnapshot().GetSnapshotId(), ChunkSize: 3},
		{RunId: sourceRunID, ChunkSize: 3},
	} {
		var data bytes.Buffer
		var eof bool
		err := k.ExportWorkspaceSnapshot(ctx, req, func(res *pb.ExportWorkspaceSnapshotResponse) error {
			if eof || res.GetOffset() != int64(data.Len()) || len(res.GetData()) > 3 || data.Len() == 0 && res.GetSnapshot().GetSha256() != sha {
				t.Fatalf("invalid stream chunk: %v", res)
			}
			eof = res.GetEof()
			_, _ = data.Write(res.GetData())
			return nil
		})
		if err != nil || !eof || data.String() != snapshotPayload {
			t.Fatalf("export: %q, eof %t, err %v", data.String(), eof, err)
		}
	}
	localBlob := filepath.Join(cfg.ArtifactsDir, "snapshots", "single.tar.gz")
	if err := os.WriteFile(localBlob, []byte(strings.Repeat("x", len(snapshotPayload))), 0o600); err != nil {
		t.Fatal(err)
	}
	err = k.ExportWorkspaceSnapshot(ctx, &pb.ExportWorkspaceSnapshotRequest{SnapshotId: "single"}, func(*pb.ExportWorkspaceSnapshotResponse) error {
		t.Fatal("export emitted data before verifying the digest")
		return nil
	})
	if err == nil {
		t.Fatal("export accepted a modified snapshot")
	}
	entries, err := os.ReadDir(filepath.Join(cfg.ScratchDir, "staging"))
	if err != nil || len(entries) != 0 {
		t.Fatalf("staging leaked: %v, %v", entries, err)
	}
}

func TestSnapshotImportSerializesCompetingOffsets(t *testing.T) {
	k, _, _, cfg := snapshotFixture(t, &hybridDriver{})
	ctx := t.Context()
	first, err := k.ImportWorkspaceSnapshot(ctx, &pb.ImportWorkspaceSnapshotRequest{Data: []byte("start")})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(cfg.ScratchDir, "staging", "import-"+first.GetUploadId()+".part")
	if got, err := os.ReadFile(path); err != nil || string(got) != "start" {
		t.Fatalf("staged upload: %q, %v", got, err)
	}
	results := make(chan error, 2)
	for range 2 {
		go func() {
			_, err := k.ImportWorkspaceSnapshot(ctx, &pb.ImportWorkspaceSnapshotRequest{
				UploadId: first.GetUploadId(), Offset: 5, Data: []byte("x"),
			})
			results <- err
		}()
	}
	var accepted, rejected int
	for range 2 {
		switch err := <-results; {
		case err == nil:
			accepted++
		case errors.Is(err, core.ErrInvalidSessionRequest):
			rejected++
		default:
			t.Fatal(err)
		}
	}
	if accepted != 1 || rejected != 1 {
		t.Fatalf("accepted=%d rejected=%d", accepted, rejected)
	}
	final, err := k.ImportWorkspaceSnapshot(ctx, &pb.ImportWorkspaceSnapshotRequest{
		UploadId: first.GetUploadId(), Offset: 6, Final: true,
	})
	if err != nil || final.GetSnapshot().GetSha256() != fmt.Sprintf("%x", sha256.Sum256([]byte("startx"))) {
		t.Fatalf("final import: %v, %v", final, err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("staged file survived completed import: %v", err)
	}
}
