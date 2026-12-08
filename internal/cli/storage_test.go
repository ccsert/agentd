package cli_test

import (
	"context"
	"crypto/sha256"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

type storageDaemon struct {
	mockDaemon
	list      func(*pb.ListManagedArtifactsRequest) *pb.ListManagedArtifactsResponse
	snapshots func(*pb.ListWorkspaceSnapshotsRequest) *pb.ListWorkspaceSnapshotsResponse
	create    func(*pb.CreateWorkspaceSnapshotRequest) *pb.CreateWorkspaceSnapshotResponse
	restore   func(*pb.RestoreWorkspaceSnapshotRequest) *pb.RestoreWorkspaceSnapshotResponse
	cleanup   func(*pb.CleanupRunWorkspaceRequest) *pb.CleanupRunWorkspaceResponse
	export    func(*pb.ExportWorkspaceSnapshotRequest, *connect.ServerStream[pb.ExportWorkspaceSnapshotResponse]) error
	upload    func(*pb.ImportWorkspaceSnapshotRequest) *pb.ImportWorkspaceSnapshotResponse
}

var _ agentdv1connect.DaemonServiceHandler = (*storageDaemon)(nil)

func (s *storageDaemon) ListManagedArtifacts(_ context.Context, req *connect.Request[pb.ListManagedArtifactsRequest]) (*connect.Response[pb.ListManagedArtifactsResponse], error) {
	return connect.NewResponse(s.list(req.Msg)), nil
}
func (s *storageDaemon) ListWorkspaceSnapshots(_ context.Context, req *connect.Request[pb.ListWorkspaceSnapshotsRequest]) (*connect.Response[pb.ListWorkspaceSnapshotsResponse], error) {
	return connect.NewResponse(s.snapshots(req.Msg)), nil
}
func (s *storageDaemon) CreateWorkspaceSnapshot(_ context.Context, req *connect.Request[pb.CreateWorkspaceSnapshotRequest]) (*connect.Response[pb.CreateWorkspaceSnapshotResponse], error) {
	return connect.NewResponse(s.create(req.Msg)), nil
}
func (s *storageDaemon) RestoreWorkspaceSnapshot(_ context.Context, req *connect.Request[pb.RestoreWorkspaceSnapshotRequest]) (*connect.Response[pb.RestoreWorkspaceSnapshotResponse], error) {
	return connect.NewResponse(s.restore(req.Msg)), nil
}
func (s *storageDaemon) CleanupRunWorkspace(_ context.Context, req *connect.Request[pb.CleanupRunWorkspaceRequest]) (*connect.Response[pb.CleanupRunWorkspaceResponse], error) {
	return connect.NewResponse(s.cleanup(req.Msg)), nil
}
func (s *storageDaemon) ExportWorkspaceSnapshot(_ context.Context, req *connect.Request[pb.ExportWorkspaceSnapshotRequest], stream *connect.ServerStream[pb.ExportWorkspaceSnapshotResponse]) error {
	return s.export(req.Msg, stream)
}
func (s *storageDaemon) ImportWorkspaceSnapshot(_ context.Context, req *connect.Request[pb.ImportWorkspaceSnapshotRequest]) (*connect.Response[pb.ImportWorkspaceSnapshotResponse], error) {
	return connect.NewResponse(s.upload(req.Msg)), nil
}

func checkStorageProto(t *testing.T, got, want proto.Message) {
	t.Helper()
	if !proto.Equal(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}

func checkStorageJSON(t *testing.T, out string, want proto.Message) {
	t.Helper()
	got := want.ProtoReflect().New().Interface()
	if err := protojson.Unmarshal([]byte(out), got); err != nil {
		t.Fatalf("decode result: %v, output: %s", err, out)
	}
	checkStorageProto(t, got, want)
}

func checkStorageOutput(t *testing.T, out string, values ...string) {
	t.Helper()
	for _, value := range values {
		if !strings.Contains(out, value) {
			t.Errorf("output %q does not include %q", out, value)
		}
	}
}

func runStorageCLI(t *testing.T, addr string, args ...string) string {
	t.Helper()
	out, stderr, err := execCLI(t, addr, nil, args...)
	if err != nil {
		t.Fatalf("%v: %v (%s)", args, err, stderr)
	}
	return out
}

func storageSnapshotRef(data []byte) *pb.WorkspaceSnapshotRef {
	return &pb.WorkspaceSnapshotRef{
		SnapshotId: "snapshot-1", RunId: "run-1", StorageDriver: "localfs",
		Branch: "topic", HasUncommitted: true, SizeBytes: int64(len(data)),
		ArtifactUri: "file:///agentd/artifacts/snapshot-1.tar.gz", Sha256: fmt.Sprintf("%x", sha256.Sum256(data)),
	}
}

func TestStorageListCLI(t *testing.T) {
	kind, status, run := pb.ManagedArtifactKind_MANAGED_ARTIFACT_KIND_SNAPSHOT, pb.ManagedArtifactStatus_MANAGED_ARTIFACT_STATUS_ARCHIVED, "run-1"
	result := &pb.ListManagedArtifactsResponse{
		Artifacts: []*pb.ManagedArtifact{{
			ArtifactId: "artifact-1", Kind: kind, Status: status, RunId: run,
			SizeBytes: 256, ExistsOnDisk: true, Path: "/agentd/artifacts/one.tar.gz",
		}},
		TotalSizeBytes: 256, ScratchDir: "/agentd/tmp", ArtifactsDir: "/agentd/artifacts", Warnings: []string{"fixture warning"},
	}
	addr := serveCLI(t, &storageDaemon{list: func(req *pb.ListManagedArtifactsRequest) *pb.ListManagedArtifactsResponse {
		if req.GetLimit() == 0 {
			checkStorageProto(t, req, &pb.ListManagedArtifactsRequest{})
		} else {
			checkStorageProto(t, req, &pb.ListManagedArtifactsRequest{
				Kind: &kind, Status: &status, RunId: &run, IncludeCleaned: true, Limit: 3,
			})
		}
		return result
	}})
	out := runStorageCLI(t, addr, "storage", "list")
	checkStorageOutput(t, out, "ID", "Kind", "Status", "Run", "Size", "Disk", "Path", "artifact-1",
		"archived", "Total size  256 B", "Scratch dir /agentd/tmp", "Artifacts dir /agentd/artifacts", "Warning: fixture warning")
	out = runStorageCLI(t, addr, "storage", "list", "--kind", "snapshot", "--status", "archived",
		"--run", run, "--include-cleaned", "--limit", "3", "--json")
	checkStorageJSON(t, out, result)
}

func TestStorageSnapshotsCLI(t *testing.T) {
	snapshot := storageSnapshotRef([]byte("bytes"))
	result := &pb.ListWorkspaceSnapshotsResponse{Snapshots: []*pb.WorkspaceSnapshotRef{snapshot}}
	addr := serveCLI(t, &storageDaemon{snapshots: func(req *pb.ListWorkspaceSnapshotsRequest) *pb.ListWorkspaceSnapshotsResponse {
		checkStorageProto(t, req, &pb.ListWorkspaceSnapshotsRequest{RunId: "run-1", Limit: 8})
		return result
	}})
	args := []string{"storage", "snapshots", "--run", "run-1", "--limit", "8"}
	out := runStorageCLI(t, addr, args...)
	checkStorageOutput(t, out, "Snapshot ID", "Uncommitted", "snapshot-1", "run-1", "localfs", "topic", "true", "5 B",
		snapshot.GetSha256()[:12], snapshot.GetArtifactUri())
	if strings.Contains(out, snapshot.GetSha256()) {
		t.Error("table included the full SHA-256")
	}
	checkStorageJSON(t, runStorageCLI(t, addr, append(args, "--json")...), result)
}

func TestStorageCreateSnapshotCLI(t *testing.T) {
	result := &pb.CreateWorkspaceSnapshotResponse{Snapshot: storageSnapshotRef([]byte("archive"))}
	t.Run("local", func(t *testing.T) {
		addr := serveCLI(t, &storageDaemon{create: func(req *pb.CreateWorkspaceSnapshotRequest) *pb.CreateWorkspaceSnapshotResponse {
			checkStorageProto(t, req, &pb.CreateWorkspaceSnapshotRequest{RunId: "run-1", StorageDriver: "localfs", TtlSeconds: 5400})
			return result
		}})
		out := runStorageCLI(t, addr, "storage", "snapshot", "run-1", "--storage-driver", "localfs", "--ttl", "90m")
		checkStorageOutput(t, out, "snapshot-1", result.GetSnapshot().GetSha256(), "7 B")
	})
	t.Run("presigned", func(t *testing.T) {
		const upload = "https://objects.example.test/snapshot?signature=fixture"
		const uri = "s3://backup/snapshot"
		addr := serveCLI(t, &storageDaemon{create: func(req *pb.CreateWorkspaceSnapshotRequest) *pb.CreateWorkspaceSnapshotResponse {
			checkStorageProto(t, req, &pb.CreateWorkspaceSnapshotRequest{RunId: "run-1", Transfer: &pb.ArtifactTransferTarget{
				UploadUrl: upload, LogicalUri: uri, Headers: map[string]string{"X-Transfer": "a=b,c", "Content-Type": "application/gzip"},
			}})
			return result
		}})
		out := runStorageCLI(t, addr, "storage", "snapshot", "run-1", "--upload-url", upload, "--logical-uri", uri,
			"--header", "X-Transfer=a=b,c", "--header", "Content-Type=application/gzip", "--json")
		checkStorageJSON(t, out, result.GetSnapshot())
		if strings.Contains(out, upload) {
			t.Error("result printed the presigned URL")
		}
	})
}

func TestWorkspaceRestoreCLI(t *testing.T) {
	snapshot := storageSnapshotRef([]byte("archive"))
	for _, remote := range []bool{false, true} {
		t.Run(fmt.Sprintf("download=%t", remote), func(t *testing.T) {
			const to = "restored"
			path, err := filepath.Abs(to)
			if err != nil {
				t.Fatal(err)
			}
			want := &pb.RestoreWorkspaceSnapshotRequest{
				DestinationPath: path, Branch: "restored/topic", DetachHead: true, WorkspaceDriver: "gitworktree",
			}
			args := []string{"workspace-restore", "--to", to, "--branch", want.Branch, "--detach-head", "--workspace-driver", want.WorkspaceDriver}
			if remote {
				want.Transfer = &pb.ArtifactTransferTarget{DownloadUrl: "https://objects.example.test/download",
					ExpectedSha256: snapshot.GetSha256(), Headers: map[string]string{"X-Transfer": "restore"}}
				args = append(args, "--download-url", want.Transfer.DownloadUrl, "--sha256", strings.ToUpper(snapshot.GetSha256()), "--header", "X-Transfer=restore", "--json")
			} else {
				want.SnapshotId = snapshot.GetSnapshotId()
				args = append(args, want.SnapshotId)
			}
			result := &pb.RestoreWorkspaceSnapshotResponse{ResolvedWorkdir: path, Snapshot: snapshot}
			addr := serveCLI(t, &storageDaemon{restore: func(req *pb.RestoreWorkspaceSnapshotRequest) *pb.RestoreWorkspaceSnapshotResponse {
				checkStorageProto(t, req, want)
				return result
			}})
			out := runStorageCLI(t, addr, args...)
			if remote {
				checkStorageJSON(t, out, result)
			} else {
				checkStorageOutput(t, out, "Restored workspace", path, snapshot.GetSnapshotId(), snapshot.GetSha256())
			}
		})
	}
}

func TestWorkspaceCleanupWithSnapshotCLI(t *testing.T) {
	snapshot := storageSnapshotRef([]byte("archive"))
	result := &pb.CleanupRunWorkspaceResponse{Cleaned: true, BranchDeleted: true, Message: "cleaned", Snapshot: snapshot}
	const upload = "https://objects.example.test/upload"
	const uri = "s3://backup/cleanup"
	addr := serveCLI(t, &storageDaemon{cleanup: func(req *pb.CleanupRunWorkspaceRequest) *pb.CleanupRunWorkspaceResponse {
		checkStorageProto(t, req, &pb.CleanupRunWorkspaceRequest{
			RunId: "run-1", Force: true, DeleteBranch: true, SnapshotBeforeCleanup: true, StorageDriver: "localfs",
			SnapshotTransfer: &pb.ArtifactTransferTarget{UploadUrl: upload, LogicalUri: uri, Headers: map[string]string{"X-Transfer": "cleanup"}},
		})
		return result
	}})
	out := runStorageCLI(t, addr, "workspace-cleanup", "run-1", "--force", "--delete-branch", "--snapshot",
		"--storage-driver", "localfs", "--upload-url", upload, "--header", "X-Transfer=cleanup", "--logical-uri", uri)
	checkStorageOutput(t, out, snapshot.GetSnapshotId(), snapshot.GetArtifactUri(), snapshot.GetSha256())
}

func TestRunSnapshotFlagsCLI(t *testing.T) {
	addr := serveCLI(t, &mockDaemon{start: func(run *pb.RunSpec) {
		checkStorageProto(t, run.GetWorkspace(), &pb.WorkspaceSpec{
			SnapshotBeforeCleanup: true, RestoreSnapshotId: "snapshot-1", StorageDriver: "localfs",
			CleanupPolicy: pb.WorktreeCleanupPolicy_WORKTREE_CLEANUP_POLICY_ALWAYS,
		})
	}})
	runStorageCLI(t, addr, "run", "--runtime", "fixture", "--watch=false", "--snapshot-before-cleanup",
		"--restore-snapshot", "snapshot-1", "--storage-driver", "localfs", "--worktree-cleanup", "always", "continue")
}

func TestStorageCLIRejectsInvalidFlags(t *testing.T) {
	for _, tc := range []struct {
		args    []string
		wantErr string
	}{
		{[]string{"storage", "list", "--kind", "unknown"}, "invalid --kind"},
		{[]string{"storage", "list", "--status", "unknown"}, "invalid --status"},
		{[]string{"storage", "snapshots", "--limit", "-1"}, "--limit must be non-negative"},
		{[]string{"storage", "snapshot", "run-1", "--ttl", "1500ms"}, "--ttl must be"},
		{[]string{"storage", "snapshot", "run-1", "--out", "x.tar.gz", "--upload-url", "https://objects.example.test"}, "none of the others"},
		{[]string{"storage", "snapshot", "run-1", "--upload-url", "https://objects.example.test", "--header", "private-value"}, "invalid --header"},
		{[]string{"storage", "import", "x.tar.gz", "--chunk-size", "0"}, "--chunk-size must be"},
		{[]string{"storage", "export", "snapshot-1"}, "required flag"},
		{[]string{"workspace-restore", "--to", "restored"}, "provide a snapshot ID"},
		{[]string{"workspace-restore", "--to", "restored", "--download-url", "https://objects.example.test", "--sha256", "wrong"}, "64 hexadecimal digits"},
		{[]string{"workspace-restore", "snapshot-1"}, "required flag"},
	} {
		t.Run(strings.Join(tc.args, " "), func(t *testing.T) {
			_, _, err := execCLI(t, "invalid://endpoint", nil, tc.args...)
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("got %v, want %q", err, tc.wantErr)
			}
			if strings.Contains(err.Error(), "private-value") {
				t.Error("validation error exposed a header value")
			}
		})
	}
}
