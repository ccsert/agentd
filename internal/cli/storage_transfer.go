package cli

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
	"github.com/spf13/cobra"
)

const (
	defaultSnapshotChunkSize = 256 * 1024
	maxImportChunkSize       = 4 * 1024 * 1024
)

func newStorageExportCmd(flags *globalFlags) *cobra.Command {
	var out string
	cmd := &cobra.Command{
		Use: "export <snapshot_id>", Short: "Export a stored workspace snapshot", Args: cobra.ExactArgs(1), SilenceUsage: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			return exportSnapshot(cmd, flags, &pb.ExportWorkspaceSnapshotRequest{SnapshotId: args[0]}, out)
		},
	}
	cmd.Flags().StringVar(&out, "out", "", "export a verified snapshot archive to this local file")
	_ = cmd.MarkFlagRequired("out")
	return cmd
}

func exportSnapshot(cmd *cobra.Command, flags *globalFlags, req *pb.ExportWorkspaceSnapshotRequest, path string) error {
	if strings.TrimSpace(path) == "" {
		return fmt.Errorf("--out requires an output file")
	}
	client, err := flags.daemonClient()
	if err != nil {
		return err
	}
	ctx, cancel := interruptContext(cmd)
	defer cancel()
	tmp, err := os.CreateTemp(filepath.Dir(path), ".agentd-snapshot-*")
	if err != nil {
		return fmt.Errorf("create temporary snapshot archive: %w", err)
	}
	defer os.Remove(tmp.Name())
	defer tmp.Close()

	stream, err := client.ExportWorkspaceSnapshot(ctx, connect.NewRequest(req))
	if err != nil {
		return fmt.Errorf("export workspace snapshot: %w", err)
	}
	defer stream.Close()
	snapshot, err := receiveSnapshot(stream, tmp)
	if err != nil {
		return err
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close snapshot archive: %w", err)
	}
	if err := os.Rename(tmp.Name(), path); err != nil {
		return fmt.Errorf("publish snapshot archive: %w", err)
	}
	return writeSnapshotResult(cmd, flags, snapshot, path)
}

func receiveSnapshot(stream *connect.ServerStreamForClient[pb.ExportWorkspaceSnapshotResponse], out io.Writer) (*pb.WorkspaceSnapshotRef, error) {
	hash := sha256.New()
	writer := io.MultiWriter(out, hash)
	var snapshot *pb.WorkspaceSnapshotRef
	var offset int64
	var eof bool
	for stream.Receive() {
		chunk := stream.Msg()
		if eof || chunk.GetOffset() != offset {
			return nil, fmt.Errorf("invalid snapshot export chunk at offset %d (expected %d before EOF)", chunk.GetOffset(), offset)
		}
		if ref := chunk.GetSnapshot(); ref != nil {
			if prior := snapshot.GetSha256(); prior != "" && !strings.EqualFold(prior, ref.GetSha256()) {
				return nil, fmt.Errorf("snapshot SHA-256 changed during export")
			}
			snapshot = ref
		}
		n, err := writer.Write(chunk.GetData())
		if err != nil {
			return nil, fmt.Errorf("write snapshot archive: %w", err)
		}
		offset += int64(n)
		eof = chunk.GetEof()
	}
	if err := stream.Err(); err != nil {
		return nil, fmt.Errorf("export workspace snapshot: %w", err)
	}
	if !eof {
		return nil, fmt.Errorf("snapshot export ended before EOF")
	}
	if snapshot.GetSha256() == "" {
		return nil, fmt.Errorf("snapshot export did not provide SHA-256")
	}
	if !strings.EqualFold(snapshot.GetSha256(), hex.EncodeToString(hash.Sum(nil))) {
		return nil, fmt.Errorf("snapshot archive SHA-256 mismatch")
	}
	return snapshot, nil
}

func newStorageImportCmd(flags *globalFlags) *cobra.Command {
	var snapshotID, driver, runID string
	var ttl time.Duration
	var chunkSize int
	cmd := &cobra.Command{
		Use: "import <file.tar.gz>", Short: "Import a workspace snapshot archive", Args: cobra.ExactArgs(1), SilenceUsage: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			if chunkSize <= 0 || chunkSize > maxImportChunkSize {
				return fmt.Errorf("--chunk-size must be between 1 and %d bytes", maxImportChunkSize)
			}
			seconds, err := snapshotTTLSeconds(ttl)
			if err != nil {
				return err
			}
			client, err := flags.daemonClient()
			if err != nil {
				return err
			}
			ctx, cancel := interruptContext(cmd)
			defer cancel()
			snapshot, err := importSnapshot(ctx, client, args[0], chunkSize, &pb.ImportWorkspaceSnapshotRequest{
				SnapshotId: snapshotID, StorageDriver: driver, RunId: runID, TtlSeconds: seconds,
			})
			if err != nil {
				return err
			}
			return writeSnapshotResult(cmd, flags, snapshot, "")
		},
	}
	f := cmd.Flags()
	f.StringVar(&snapshotID, "snapshot-id", "", "snapshot ID to assign")
	f.StringVar(&driver, "storage-driver", "", "snapshot storage driver")
	f.StringVar(&runID, "run", "", "run ID associated with the snapshot")
	f.DurationVar(&ttl, "ttl", 0, "snapshot retention duration (defaults to daemon policy)")
	f.IntVar(&chunkSize, "chunk-size", defaultSnapshotChunkSize, "upload chunk size in bytes (up to 4 MiB)")
	return cmd
}

func importSnapshot(ctx context.Context, client agentdv1connect.DaemonServiceClient, path string, chunkSize int, req *pb.ImportWorkspaceSnapshotRequest) (*pb.WorkspaceSnapshotRef, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open snapshot archive: %w", err)
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return nil, fmt.Errorf("stat snapshot archive: %w", err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("snapshot archive must be a regular file")
	}
	hash := sha256.New()
	size, err := io.Copy(hash, file)
	if err != nil {
		return nil, fmt.Errorf("hash snapshot archive: %w", err)
	}
	if size == 0 {
		return nil, fmt.Errorf("snapshot archive is empty")
	}
	req.ExpectedSha256 = hex.EncodeToString(hash.Sum(nil))
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return nil, fmt.Errorf("rewind snapshot archive: %w", err)
	}

	buffer := make([]byte, min(int64(chunkSize), size))
	for req.Offset < size {
		end := min(req.Offset+int64(chunkSize), size)
		req.Data = buffer[:end-req.Offset]
		if _, err := io.ReadFull(file, req.Data); err != nil {
			return nil, fmt.Errorf("read snapshot archive at offset %d: %w", req.Offset, err)
		}
		req.Final = end == size
		resp, err := client.ImportWorkspaceSnapshot(ctx, connect.NewRequest(req))
		if err != nil {
			return nil, fmt.Errorf("import workspace snapshot at offset %d: %w", req.Offset, err)
		}
		if resp.Msg.GetReceivedBytes() != end || resp.Msg.GetCompleted() != req.Final {
			return nil, fmt.Errorf("unexpected snapshot upload progress after offset %d", req.Offset)
		}
		if req.Final {
			return resp.Msg.GetSnapshot(), nil
		}
		id := resp.Msg.GetUploadId()
		if id == "" || (req.UploadId != "" && req.UploadId != id) {
			return nil, fmt.Errorf("invalid upload ID at snapshot offset %d", req.Offset)
		}
		req.UploadId, req.Offset = id, end
	}
	return nil, fmt.Errorf("snapshot upload did not complete")
}
