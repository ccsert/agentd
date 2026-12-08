package cli

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/textproto"
	"path/filepath"
	"strings"
	"text/tabwriter"
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
	"github.com/spf13/cobra"
	"golang.org/x/net/http/httpguts"
)

type snapshotUploadOptions struct {
	driver, uploadURL, logicalURI string
	headers                       []string
}

func (opts *snapshotUploadOptions) bind(cmd *cobra.Command) {
	f := cmd.Flags()
	f.StringVar(&opts.driver, "storage-driver", "", "snapshot storage driver")
	f.StringVar(&opts.uploadURL, "upload-url", "", "presigned snapshot upload URL")
	f.StringVar(&opts.logicalURI, "logical-uri", "", "logical URI for the snapshot")
	f.StringArrayVar(&opts.headers, "header", nil, "transfer header Key=Value (repeatable)")
}

func (opts snapshotUploadOptions) transfer() (*pb.ArtifactTransferTarget, error) {
	if opts.uploadURL == "" && len(opts.headers) != 0 {
		return nil, fmt.Errorf("--header requires --upload-url")
	}
	if opts.uploadURL == "" && opts.logicalURI == "" {
		return nil, nil
	}
	headers, err := snapshotHeaders(opts.headers)
	if err != nil {
		return nil, err
	}
	return &pb.ArtifactTransferTarget{UploadUrl: opts.uploadURL, Headers: headers, LogicalUri: opts.logicalURI}, nil
}

func snapshotHeaders(entries []string) (map[string]string, error) {
	if len(entries) == 0 {
		return nil, nil
	}
	headers := make(map[string]string, len(entries))
	for i, entry := range entries {
		key, value, ok := strings.Cut(entry, "=")
		if !ok || !httpguts.ValidHeaderFieldName(key) || !httpguts.ValidHeaderFieldValue(value) {
			return nil, fmt.Errorf("invalid --header #%d (expected Key=Value)", i+1)
		}
		key = textproto.CanonicalMIMEHeaderKey(key)
		if _, exists := headers[key]; exists {
			return nil, fmt.Errorf("duplicate --header #%d", i+1)
		}
		headers[key] = value
	}
	return headers, nil
}

func snapshotTTLSeconds(ttl time.Duration) (int64, error) {
	if ttl < 0 || ttl%time.Second != 0 {
		return 0, fmt.Errorf("--ttl must be a non-negative whole number of seconds")
	}
	return int64(ttl / time.Second), nil
}

func newStorageSnapshotCmd(flags *globalFlags) *cobra.Command {
	var opts snapshotUploadOptions
	var ttl time.Duration
	var out string
	cmd := &cobra.Command{
		Use: "snapshot <run_id>", Short: "Create or export a workspace snapshot", Args: cobra.ExactArgs(1), SilenceUsage: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			if cmd.Flags().Changed("out") {
				return exportSnapshot(cmd, flags, &pb.ExportWorkspaceSnapshotRequest{RunId: args[0]}, out)
			}
			transfer, err := opts.transfer()
			if err != nil {
				return err
			}
			seconds, err := snapshotTTLSeconds(ttl)
			if err != nil {
				return err
			}
			client, err := flags.daemonClient()
			if err != nil {
				return err
			}
			resp, err := client.CreateWorkspaceSnapshot(cmd.Context(), connect.NewRequest(&pb.CreateWorkspaceSnapshotRequest{
				RunId: args[0], StorageDriver: opts.driver, Transfer: transfer, TtlSeconds: seconds,
			}))
			if err != nil {
				return fmt.Errorf("create workspace snapshot: %w", err)
			}
			return writeSnapshotResult(cmd, flags, resp.Msg.GetSnapshot(), "")
		},
	}
	opts.bind(cmd)
	cmd.Flags().DurationVar(&ttl, "ttl", 0, "snapshot retention duration (defaults to daemon policy)")
	cmd.Flags().StringVar(&out, "out", "", "export a verified snapshot archive to this local file")
	for _, name := range []string{"storage-driver", "upload-url", "header", "logical-uri", "ttl"} {
		cmd.MarkFlagsMutuallyExclusive("out", name)
	}
	return cmd
}

func newWorkspaceRestoreCmd(flags *globalFlags) *cobra.Command {
	var to, downloadURL, sha, branch, driver string
	var detach bool
	var headers []string
	cmd := &cobra.Command{
		Use: "workspace-restore [snapshot_id]", Short: "Restore a workspace snapshot", Args: cobra.MaximumNArgs(1), SilenceUsage: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			req, err := workspaceRestoreRequest(args, to, downloadURL, sha, headers)
			if err != nil {
				return err
			}
			req.Branch, req.DetachHead, req.WorkspaceDriver = branch, detach, driver
			client, err := flags.daemonClient()
			if err != nil {
				return err
			}
			resp, err := client.RestoreWorkspaceSnapshot(cmd.Context(), connect.NewRequest(req))
			if err != nil {
				return fmt.Errorf("restore workspace snapshot: %w", err)
			}
			if flags.jsonOut {
				return writeProtoLine(cmd.OutOrStdout(), resp.Msg)
			}
			w := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 4, 2, ' ', 0)
			fmt.Fprintf(w, "Restored workspace\t%s\n", resp.Msg.GetResolvedWorkdir())
			if snapshot := resp.Msg.GetSnapshot(); snapshot != nil {
				writeSnapshotFields(w, snapshot)
			}
			return w.Flush()
		},
	}
	f := cmd.Flags()
	f.StringVar(&to, "to", "", "destination workspace directory on the daemon host")
	f.StringVar(&downloadURL, "download-url", "", "presigned snapshot download URL")
	f.StringVar(&sha, "sha256", "", "expected SHA-256 of the downloaded archive")
	f.StringArrayVar(&headers, "header", nil, "transfer header Key=Value (repeatable)")
	f.StringVar(&branch, "branch", "", "branch name for the restored workspace")
	f.BoolVar(&detach, "detach-head", false, "restore with detached HEAD")
	f.StringVar(&driver, "workspace-driver", "", "workspace driver to restore with")
	_ = cmd.MarkFlagRequired("to")
	return cmd
}

func workspaceRestoreRequest(args []string, to, downloadURL, sha string, headers []string) (*pb.RestoreWorkspaceSnapshotRequest, error) {
	req := &pb.RestoreWorkspaceSnapshotRequest{}
	if len(args) > 0 {
		req.SnapshotId = args[0]
	}
	switch {
	case downloadURL != "":
		digest, err := hex.DecodeString(sha)
		if err != nil || len(digest) != sha256.Size {
			return nil, fmt.Errorf("--download-url requires --sha256 with 64 hexadecimal digits")
		}
		fields, err := snapshotHeaders(headers)
		if err != nil {
			return nil, err
		}
		req.Transfer = &pb.ArtifactTransferTarget{DownloadUrl: downloadURL, ExpectedSha256: strings.ToLower(sha), Headers: fields}
	case sha != "" || len(headers) > 0:
		return nil, fmt.Errorf("--sha256 and --header require --download-url")
	case strings.TrimSpace(req.SnapshotId) == "":
		return nil, fmt.Errorf("provide a snapshot ID or --download-url with --sha256")
	}
	if strings.TrimSpace(to) == "" {
		return nil, fmt.Errorf("--to requires a destination directory")
	}
	var err error
	req.DestinationPath, err = filepath.Abs(to)
	if err != nil {
		return nil, fmt.Errorf("resolve --to: %w", err)
	}
	return req, nil
}
