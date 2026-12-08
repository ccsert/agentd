package cli_test

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
)

func TestStorageExportCLI(t *testing.T) {
	data := []byte("archive bytes streamed in pieces")
	ref := storageSnapshotRef(data)
	for _, tt := range []struct {
		name          string
		args          []string
		want          *pb.ExportWorkspaceSnapshotRequest
		metadataFirst bool
	}{
		{"by snapshot ID", []string{"storage", "export", "snapshot-1"}, &pb.ExportWorkspaceSnapshotRequest{SnapshotId: "snapshot-1"}, true},
		{"on demand", []string{"storage", "snapshot", "run-1"}, &pb.ExportWorkspaceSnapshotRequest{RunId: "run-1"}, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			target := filepath.Join(dir, "snapshot.tar.gz")
			addr := serveCLI(t, &storageDaemon{export: func(req *pb.ExportWorkspaceSnapshotRequest, stream *connect.ServerStream[pb.ExportWorkspaceSnapshotResponse]) error {
				checkStorageProto(t, req, tt.want)
				for offset := 0; offset < len(data); {
					end := min(offset+7, len(data))
					chunk := &pb.ExportWorkspaceSnapshotResponse{Data: data[offset:end], Offset: int64(offset)}
					if offset == 0 && tt.metadataFirst {
						chunk.Snapshot = ref
					}
					if err := stream.Send(chunk); err != nil {
						return err
					}
					offset = end
				}
				final := &pb.ExportWorkspaceSnapshotResponse{Offset: int64(len(data)), Eof: true}
				if !tt.metadataFirst {
					final.Snapshot = ref
				}
				return stream.Send(final)
			}})
			out := runStorageCLI(t, addr, append(tt.args, "--out", target, "--json")...)
			checkStorageJSON(t, out, ref)
			checkSnapshotFile(t, target, data)
		})
	}
}

func TestStorageExportFailureDoesNotPublishCLI(t *testing.T) {
	data := []byte("archive bytes")
	for _, tt := range []struct {
		name string
		ref  *pb.WorkspaceSnapshotRef
		eof  bool
		pos  int64
		err  error
		want string
	}{
		{name: "digest mismatch", ref: storageSnapshotRef([]byte("different bytes")), eof: true, want: "SHA-256 mismatch"},
		{name: "truncated stream", ref: storageSnapshotRef(data), want: "ended before EOF"},
		{name: "missing metadata", eof: true, want: "did not provide SHA-256"},
		{name: "offset gap", ref: storageSnapshotRef(data), eof: true, pos: 10, want: "invalid snapshot export chunk"},
		{name: "RPC error after EOF", ref: storageSnapshotRef(data), eof: true, err: connect.NewError(connect.CodeInternal, errors.New("stream failed")), want: "stream failed"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			target := filepath.Join(dir, "existing.tar.gz")
			old := []byte("existing snapshot")
			if err := os.WriteFile(target, old, 0o600); err != nil {
				t.Fatal(err)
			}
			addr := serveCLI(t, &storageDaemon{export: func(_ *pb.ExportWorkspaceSnapshotRequest, stream *connect.ServerStream[pb.ExportWorkspaceSnapshotResponse]) error {
				if err := stream.Send(&pb.ExportWorkspaceSnapshotResponse{Data: data, Snapshot: tt.ref, Eof: tt.eof, Offset: tt.pos}); err != nil {
					return err
				}
				return tt.err
			}})
			_, _, err := execCLI(t, addr, nil, "storage", "export", "snapshot-1", "--out", target)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("got %v, want %q", err, tt.want)
			}
			checkSnapshotFile(t, target, old)
		})
	}
}

func checkSnapshotFile(t *testing.T, target string, want []byte) {
	t.Helper()
	got, err := os.ReadFile(target)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("archive = %q, err = %v, want %q", got, err, want)
	}
	files, err := os.ReadDir(filepath.Dir(target))
	if err != nil || len(files) != 1 || files[0].Name() != filepath.Base(target) {
		t.Fatalf("unexpected output directory contents: %v, err = %v", files, err)
	}
}

func TestStorageImportCLI(t *testing.T) {
	for _, tt := range []struct {
		name string
		size int
		flag string
		step int
	}{
		{"small", 19, "", 19},
		{"default chunks", 256*1024 + 17, "", 256 * 1024},
		{"explicit exact multiple", 24, "8", 8},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var calls atomic.Int64
			data := make([]byte, tt.size)
			for i := range data {
				data[i] = byte(i % 251)
			}
			ref := storageSnapshotRef(data)
			target := filepath.Join(t.TempDir(), "snapshot.tar.gz")
			if err := os.WriteFile(target, data, 0o600); err != nil {
				t.Fatal(err)
			}
			addr := serveCLI(t, &storageDaemon{upload: func(req *pb.ImportWorkspaceSnapshotRequest) *pb.ImportWorkspaceSnapshotResponse {
				offset := int(calls.Add(1)-1) * tt.step
				if offset >= len(data) {
					t.Error("upload sent an extra chunk")
					return &pb.ImportWorkspaceSnapshotResponse{}
				}
				end := min(offset+tt.step, len(data))
				final := end == len(data)
				want := &pb.ImportWorkspaceSnapshotRequest{
					SnapshotId: "snapshot-1", StorageDriver: "localfs", RunId: "run-1", TtlSeconds: 3600,
					Offset: int64(offset), Data: data[offset:end], Final: final, ExpectedSha256: ref.GetSha256(),
				}
				if offset != 0 {
					want.UploadId = "upload-1"
				}
				checkStorageProto(t, req, want)
				result := &pb.ImportWorkspaceSnapshotResponse{UploadId: "upload-1", ReceivedBytes: int64(end), Completed: final}
				if final {
					result.Snapshot = ref
				}
				return result
			}})
			args := []string{"storage", "import", target, "--snapshot-id", "snapshot-1", "--storage-driver", "localfs",
				"--run", "run-1", "--ttl", "1h", "--json"}
			if tt.flag != "" {
				args = append(args, "--chunk-size", tt.flag)
			}
			checkStorageJSON(t, runStorageCLI(t, addr, args...), ref)
			if got, want := calls.Load(), int64((tt.size+tt.step-1)/tt.step); got != want {
				t.Errorf("upload calls = %d, want %d", got, want)
			}
		})
	}
}
