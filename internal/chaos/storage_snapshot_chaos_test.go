// SPDX-License-Identifier: Apache-2.0

package chaos_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"agentd.dev/agentd/internal/app"
	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/transport"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
)

func TestChaos13StorageInventorySnapshotsAndTransfer(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is unavailable")
	}
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	// Mock allowlisted presigned S3 server + denied SSRF host.
	const (
		presignedSig = "XAmzChaosSigSecret987654321"
		presignedTok = "Bearer-Chaos-S3-Token-123456"
	)
	var s3Mu sync.Mutex
	s3Objects := make(map[string][]byte)
	allowlistedS3 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("X-Amz-Signature") != presignedSig || r.Header.Get("X-Presigned-Auth") != presignedTok {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		switch r.Method {
		case http.MethodPut:
			body, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			s3Mu.Lock()
			s3Objects[r.URL.Path] = body
			s3Mu.Unlock()
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			s3Mu.Lock()
			body, ok := s3Objects[r.URL.Path]
			s3Mu.Unlock()
			if !ok {
				http.NotFound(w, r)
				return
			}
			_, _ = w.Write(body)
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	}))
	defer allowlistedS3.Close()
	allowlistedURL, err := url.Parse(allowlistedS3.URL)
	if err != nil {
		t.Fatal(err)
	}

	deniedS3 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		t.Error("denied un-allowlisted host must never receive HTTP requests")
		w.WriteHeader(http.StatusOK)
	}))
	defer deniedS3.Close()

	// Pre-seed crash leftovers under profile scratch_dir BEFORE app.Compose.
	dataDir := filepath.Join(root, "daemon")
	scratchDir := filepath.Join(dataDir, "tmp")
	crashDirs := []string{
		filepath.Join(scratchDir, "runtime-cfg", "crashed-codex-cfg"),
		filepath.Join(scratchDir, "skills", "crashed-skills"),
		filepath.Join(scratchDir, "staging", "crashed-staging"),
	}
	for _, dir := range crashDirs {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		writeControlsFile(t, filepath.Join(dir, "stale.txt"), "stale crash data")
	}

	cfg := config.Config{
		Profile:              "chaos13",
		DataDir:              dataDir,
		ScratchDir:           scratchDir,
		ArtifactsDir:         filepath.Join(dataDir, "artifacts"),
		PluginsDir:           filepath.Join(root, "plugins"),
		RuntimesDir:          filepath.Join(root, "runtimes"),
		HooksDir:             filepath.Join(root, "hooks"),
		AllowedWorkspaceRoot: []string{root},
		AllowedArtifactHosts: []string{allowlistedURL.Host},
		LocalAuth:            true,
	}

	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	application, err := app.Compose(ctx, cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		shutdown, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		_ = application.Kernel.Shutdown(shutdown)
		application.Close()
	})

	// 1. Verify startup crash sweep removed all crash-leftover scratch directories.
	for _, dir := range crashDirs {
		if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("crash leftover %s was not swept on startup: %v", dir, err)
		}
	}

	driver := &controlsDriver{
		chaosDriver: chaosDriver{machine: cfg.Profile, opened: make(chan *chaosSession, 1)},
		requests:    make(chan spi.OpenRequest, 1),
	}
	application.Runtimes.MustRegister(driver)

	const auth = "chaos-13-token"
	server := httptest.NewServer(transport.NewDaemonServer(cfg, application.MachineID, application.Kernel).WithLocalAuthToken(auth).Handler())
	t.Cleanup(server.Close)
	client := agentdv1connect.NewDaemonServiceClient(server.Client(), server.URL)

	// Prepare source Git repo with .gitignore.
	repo := filepath.Join(root, "repo")
	if err := os.MkdirAll(repo, 0o755); err != nil {
		t.Fatal(err)
	}
	runProfileCommand(t, ctx, repo, "git", "init", "-b", "main")
	runProfileCommand(t, ctx, repo, "git", "config", "user.email", "chaos@example.test")
	runProfileCommand(t, ctx, repo, "git", "config", "user.name", "Chaos")
	writeControlsFile(t, filepath.Join(repo, ".gitignore"), "node_modules/\n")
	writeControlsFile(t, filepath.Join(repo, "app.txt"), "v1\n")
	runProfileCommand(t, ctx, repo, "git", "add", ".gitignore", "app.txt")
	runProfileCommand(t, ctx, repo, "git", "commit", "-m", "initial")

	// 2. Start run with custom worktree_path + skill projection, verify scratch isolation,
	// commit + uncommitted + untracked + ignored files, then CleanupRunWorkspace --snapshot + Restore!
	customWT := filepath.Join(root, "custom-wt-1")
	started, err := client.StartRun(ctx, chaosAuth(&pb.StartRunRequest{
		Spec: &pb.RunSpec{
			RunId:     "run-snap-1",
			RuntimeId: driver.ID(),
			Prompt:    "snapshot test",
			Workspace: &pb.WorkspaceSpec{
				Mode:          pb.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE,
				LocalPath:     repo,
				WorktreePath:  customWT,
				CleanupPolicy: pb.WorktreeCleanupPolicy_WORKTREE_CLEANUP_POLICY_KEEP,
			},
			Skills: []*pb.SkillSpec{{Name: "gate13", Content: "# Gate 13 skill"}},
		},
	}, auth))
	if err != nil {
		t.Fatal(err)
	}
	openReq := awaitChaos(t, driver.requests, "open req 1")
	session := awaitChaos(t, driver.opened, "session 1")

	// Verify openReq.ScratchDir and materialized skills live inside Profile scratch_dir (NOT /tmp).
	if openReq.ScratchDir != scratchDir {
		t.Fatalf("openReq.ScratchDir = %q, want %q", openReq.ScratchDir, scratchDir)
	}
	if openReq.Skills == nil || !strings.HasPrefix(openReq.Skills.RootDir, scratchDir) {
		t.Fatalf("skills materialized outside scratch_dir: %+v", openReq.Skills)
	}

	// Verify ListManagedArtifacts reports the active custom worktree and skill projection.
	inv, err := client.ListManagedArtifacts(ctx, chaosAuth(&pb.ListManagedArtifactsRequest{}, auth))
	if err != nil {
		t.Fatal(err)
	}
	var sawWT, sawSkill bool
	for _, a := range inv.Msg.GetArtifacts() {
		if a.GetKind() == pb.ManagedArtifactKind_MANAGED_ARTIFACT_KIND_WORKTREE && a.GetPath() == customWT {
			sawWT = true
		}
		if a.GetKind() == pb.ManagedArtifactKind_MANAGED_ARTIFACT_KIND_SKILL_PROJECTION && a.GetRunId() == "run-snap-1" {
			sawSkill = true
		}
	}
	if !sawWT || !sawSkill {
		t.Fatalf("inventory missing active worktree (%v) or skill (%v): %+v", sawWT, sawSkill, inv.Msg.GetArtifacts())
	}

	// Mutate worktree: 1 new commit + 1 unstaged modification + 1 untracked file + 1 ignored node_modules file.
	writeControlsFile(t, filepath.Join(customWT, "committed.txt"), "committed-v2\n")
	runProfileCommand(t, ctx, customWT, "git", "add", "committed.txt")
	runProfileCommand(t, ctx, customWT, "git", "commit", "-m", "agent commit")
	writeControlsFile(t, filepath.Join(customWT, "app.txt"), "v1-unstaged-edit\n")
	writeControlsFile(t, filepath.Join(customWT, "untracked.txt"), "brand-new-untracked\n")
	if err := os.MkdirAll(filepath.Join(customWT, "node_modules"), 0o755); err != nil {
		t.Fatal(err)
	}
	writeControlsFile(t, filepath.Join(customWT, "node_modules", "junk.js"), "ignored-huge-file")

	// Complete run 1.
	session.events <- &pb.RecordEnvelope{Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
		Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL, RunState: pb.RunState_RUN_STATE_SUCCEEDED,
		CleanupState: pb.CleanupState_CLEANUP_STATE_CONFIRMED,
	}}}
	close(session.events)
	_ = readControlsStream(t, ctx, client, auth, started.Msg.GetStreamId())

	// 3. Upload snapshot to allowlisted presigned S3 (with secret query sig + header) AND verify un-allowlisted SSRF fails closed!
	_, err = client.CreateWorkspaceSnapshot(ctx, chaosAuth(&pb.CreateWorkspaceSnapshotRequest{
		RunId: "run-snap-1",
		Transfer: &pb.ArtifactTransferTarget{
			UploadUrl: deniedS3.URL + "/evil.tar.gz",
		},
	}, auth))
	if connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("un-allowlisted SSRF upload = %v, want PermissionDenied", err)
	}

	s3UploadURL := allowlistedS3.URL + "/snapshots/run-snap-1.tar.gz?X-Amz-Signature=" + presignedSig
	s3Snap, err := client.CreateWorkspaceSnapshot(ctx, chaosAuth(&pb.CreateWorkspaceSnapshotRequest{
		RunId: "run-snap-1",
		Transfer: &pb.ArtifactTransferTarget{
			UploadUrl:  s3UploadURL,
			Headers:    map[string]string{"X-Presigned-Auth": presignedTok},
			LogicalUri: "s3://platform-bucket/snapshots/run-snap-1.tar.gz",
		},
	}, auth))
	if err != nil {
		t.Fatalf("presigned S3 snapshot upload failed: %v", err)
	}
	if s3Snap.Msg.GetSnapshot().GetArtifactUri() != "s3://platform-bucket/snapshots/run-snap-1.tar.gz" ||
		len(s3Snap.Msg.GetSnapshot().GetSha256()) != 64 {
		t.Fatalf("unexpected S3 snapshot ref: %+v", s3Snap.Msg.GetSnapshot())
	}

	// Verify presigned query signature & auth header NEVER reached SQLite DB or WAL!
	for _, dbFile := range []string{cfg.StateDBPath(), cfg.StateDBPath() + "-wal"} {
		raw, err := os.ReadFile(dbFile)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			t.Fatal(err)
		}
		if bytes.Contains(raw, []byte(presignedSig)) || bytes.Contains(raw, []byte(presignedTok)) {
			t.Fatalf("presigned secret leaked into %s", dbFile)
		}
	}

	// CleanupRunWorkspace with snapshot_before_cleanup=true (localfs) + force + delete_branch!
	cleaned, err := client.CleanupRunWorkspace(ctx, chaosAuth(&pb.CleanupRunWorkspaceRequest{
		RunId:                 "run-snap-1",
		Force:                 true,
		DeleteBranch:          true,
		SnapshotBeforeCleanup: true,
	}, auth))
	if err != nil || !cleaned.Msg.GetCleaned() || !cleaned.Msg.GetBranchDeleted() || cleaned.Msg.GetSnapshot().GetSnapshotId() == "" {
		t.Fatalf("CleanupRunWorkspace --snapshot = %v, %v", cleaned, err)
	}
	if _, err := os.Stat(customWT); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("worktree still exists after cleanup: %v", err)
	}
	localSnapID := cleaned.Msg.GetSnapshot().GetSnapshotId()
	localSnapSHA := cleaned.Msg.GetSnapshot().GetSha256()

	// Restore local snapshot into a brand-new directory and verify commit + unstaged + untracked restored, node_modules excluded!
	restoredLocal := filepath.Join(root, "restored-local")
	restored, err := client.RestoreWorkspaceSnapshot(ctx, chaosAuth(&pb.RestoreWorkspaceSnapshotRequest{
		SnapshotId:      localSnapID,
		DestinationPath: restoredLocal,
	}, auth))
	if err != nil || restored.Msg.GetResolvedWorkdir() != restoredLocal {
		t.Fatalf("RestoreWorkspaceSnapshot = %v, %v", restored, err)
	}
	assertRestoredWorktreeContents(t, restoredLocal)

	// Tampered SHA-256 on presigned download MUST fail closed!
	badSHA := strings.Repeat("0", 64)
	if badSHA == s3Snap.Msg.GetSnapshot().GetSha256() {
		badSHA = strings.Repeat("f", 64)
	}
	_, err = client.RestoreWorkspaceSnapshot(ctx, chaosAuth(&pb.RestoreWorkspaceSnapshotRequest{
		DestinationPath: filepath.Join(root, "restored-tampered"),
		Transfer: &pb.ArtifactTransferTarget{
			DownloadUrl:    s3UploadURL,
			Headers:        map[string]string{"X-Presigned-Auth": presignedTok},
			ExpectedSha256: badSHA,
		},
	}, auth))
	if err == nil {
		t.Fatal("tampered expected_sha256 download succeeded unexpectedly")
	}

	// Start a NEW run directly via WorkspaceSpec.RestoreTransfer (platform injects presigned S3 URL + expected_sha256)!
	restoredForRun := filepath.Join(root, "restored-s3-run")
	started2, err := client.StartRun(ctx, chaosAuth(&pb.StartRunRequest{
		Spec: &pb.RunSpec{
			RunId:     "run-from-s3",
			RuntimeId: driver.ID(),
			Prompt:    "continue from S3 snapshot",
			Workspace: &pb.WorkspaceSpec{
				Mode:         pb.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE,
				WorktreePath: restoredForRun,
				RestoreTransfer: &pb.ArtifactTransferTarget{
					DownloadUrl:    s3UploadURL,
					Headers:        map[string]string{"X-Presigned-Auth": presignedTok},
					ExpectedSha256: s3Snap.Msg.GetSnapshot().GetSha256(),
				},
			},
		},
	}, auth))
	if err != nil {
		t.Fatalf("StartRun with RestoreTransfer failed: %v", err)
	}
	openReq2 := awaitChaos(t, driver.requests, "open req 2")
	session2 := awaitChaos(t, driver.opened, "session 2")
	assertRestoredWorktreeContents(t, openReq2.ResolvedWorkdir)
	session2.events <- &pb.RecordEnvelope{Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
		Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL, RunState: pb.RunState_RUN_STATE_SUCCEEDED,
		CleanupState: pb.CleanupState_CLEANUP_STATE_CONFIRMED,
	}}}
	close(session2.events)
	_ = readControlsStream(t, ctx, client, auth, started2.Msg.GetStreamId())

	// 4. In-band streaming ExportWorkspaceSnapshot + multi-chunk ImportWorkspaceSnapshot -> Restore!
	exportStream, err := client.ExportWorkspaceSnapshot(ctx, chaosAuth(&pb.ExportWorkspaceSnapshotRequest{
		SnapshotId: localSnapID,
		ChunkSize:  4096,
	}, auth))
	if err != nil {
		t.Fatal(err)
	}
	var exported bytes.Buffer
	for exportStream.Receive() {
		exported.Write(exportStream.Msg().GetData())
	}
	if err := exportStream.Err(); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(exported.Bytes())
	if gotSHA := hex.EncodeToString(sum[:]); gotSHA != localSnapSHA {
		t.Fatalf("exported stream sha256 = %s, want %s", gotSHA, localSnapSHA)
	}

	raw := exported.Bytes()
	mid := len(raw) / 2
	firstChunk, err := client.ImportWorkspaceSnapshot(ctx, chaosAuth(&pb.ImportWorkspaceSnapshotRequest{
		SnapshotId: "imported-snap-13",
		Offset:     0,
		Data:       raw[:mid],
		Final:      false,
		TtlSeconds: 1,
	}, auth))
	if err != nil || firstChunk.Msg.GetCompleted() || firstChunk.Msg.GetUploadId() == "" {
		t.Fatalf("first import chunk = %v, %v", firstChunk, err)
	}
	finalChunk, err := client.ImportWorkspaceSnapshot(ctx, chaosAuth(&pb.ImportWorkspaceSnapshotRequest{
		UploadId:       firstChunk.Msg.GetUploadId(),
		SnapshotId:     "imported-snap-13",
		Offset:         int64(mid),
		Data:           raw[mid:],
		Final:          true,
		ExpectedSha256: localSnapSHA,
		TtlSeconds:     1,
	}, auth))
	if err != nil || !finalChunk.Msg.GetCompleted() || finalChunk.Msg.GetSnapshot().GetSnapshotId() != "imported-snap-13" {
		t.Fatalf("final import chunk = %v, %v", finalChunk, err)
	}

	restoredImported := filepath.Join(root, "restored-imported")
	if _, err := client.RestoreWorkspaceSnapshot(ctx, chaosAuth(&pb.RestoreWorkspaceSnapshotRequest{
		SnapshotId:      "imported-snap-13",
		DestinationPath: restoredImported,
	}, auth)); err != nil {
		t.Fatalf("restore imported snapshot: %v", err)
	}
	assertRestoredWorktreeContents(t, restoredImported)

	// 5. Extended RunGC cleans expired snapshots, scratch orphans, and retained custom-path worktrees.
	orphanScratch := filepath.Join(scratchDir, "staging", "gc-orphan-dir")
	if err := os.MkdirAll(orphanScratch, 0o700); err != nil {
		t.Fatal(err)
	}
	writeControlsFile(t, filepath.Join(orphanScratch, "orphan.bin"), "orphan-bytes")
	past := time.Now().Add(-2 * time.Hour)
	_ = os.Chtimes(orphanScratch, past, past)
	time.Sleep(1100 * time.Millisecond) // let ttl_seconds=1 imported snapshot expire

	gcRes, err := client.RunGC(ctx, chaosAuth(&pb.RunGCRequest{
		OlderThanSeconds: 60,
		PruneWorktrees:   true,
	}, auth))
	if err != nil {
		t.Fatalf("RunGC failed: %v", err)
	}
	if gcRes.Msg.GetFreedBytes() <= 0 {
		t.Fatalf("expected RunGC to free bytes for expired snapshot/orphans, got %+v", gcRes.Msg)
	}
	if _, err := os.Stat(orphanScratch); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("scratch orphan still present after GC: %v", err)
	}
	snaps, err := client.ListWorkspaceSnapshots(ctx, chaosAuth(&pb.ListWorkspaceSnapshotsRequest{}, auth))
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range snaps.Msg.GetSnapshots() {
		if s.GetSnapshotId() == "imported-snap-13" {
			t.Fatal("expired snapshot imported-snap-13 was not removed by RunGC")
		}
	}
}

func assertRestoredWorktreeContents(t *testing.T, dir string) {
	t.Helper()
	if got, err := os.ReadFile(filepath.Join(dir, "committed.txt")); err != nil || string(got) != "committed-v2\n" {
		t.Fatalf("restored committed.txt = %q, %v", got, err)
	}
	if got, err := os.ReadFile(filepath.Join(dir, "app.txt")); err != nil || string(got) != "v1-unstaged-edit\n" {
		t.Fatalf("restored app.txt = %q, %v", got, err)
	}
	if got, err := os.ReadFile(filepath.Join(dir, "untracked.txt")); err != nil || string(got) != "brand-new-untracked\n" {
		t.Fatalf("restored untracked.txt = %q, %v", got, err)
	}
	if _, err := os.Stat(filepath.Join(dir, "node_modules", "junk.js")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("ignored node_modules/junk.js should not be included in snapshot: %v", err)
	}
}
