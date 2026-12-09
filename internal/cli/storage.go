package cli

import (
	"fmt"
	"io"
	"text/tabwriter"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
	"github.com/spf13/cobra"
)

const (
	artifactKindPrefix   = "MANAGED_ARTIFACT_KIND_"
	artifactStatusPrefix = "MANAGED_ARTIFACT_STATUS_"
)

func newStorageCmd(flags *globalFlags) *cobra.Command {
	cmd := &cobra.Command{Use: "storage", Short: "Inspect managed artifacts and transfer workspace snapshots"}
	cmd.AddCommand(
		newStorageListCmd(flags), newStorageSnapshotsCmd(flags), newStorageSnapshotCmd(flags),
		newStorageImportCmd(flags), newStorageExportCmd(flags),
	)
	return cmd
}

func newStorageListCmd(flags *globalFlags) *cobra.Command {
	var kind, status, run string
	var includeCleaned bool
	var limit int32
	cmd := &cobra.Command{
		Use: "list", Aliases: []string{"inventory"}, Short: "List managed artifacts and disk usage", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			req := &pb.ListManagedArtifactsRequest{IncludeCleaned: includeCleaned, Limit: limit}
			if limit < 0 {
				return fmt.Errorf("--limit must be non-negative")
			}
			if cmd.Flags().Changed("kind") {
				value, err := parseHybridEnum[pb.ManagedArtifactKind]("kind", kind, artifactKindPrefix)
				if err != nil {
					return err
				}
				req.Kind = &value
			}
			if cmd.Flags().Changed("status") {
				value, err := parseHybridEnum[pb.ManagedArtifactStatus]("status", status, artifactStatusPrefix)
				if err != nil {
					return err
				}
				req.Status = &value
			}
			if cmd.Flags().Changed("run") {
				req.RunId = &run
			}
			client, err := flags.daemonClient()
			if err != nil {
				return err
			}
			resp, err := client.ListManagedArtifacts(cmd.Context(), connect.NewRequest(req))
			if err != nil {
				return fmt.Errorf("list managed artifacts: %w", err)
			}
			if flags.jsonOut {
				return writeProtoLine(cmd.OutOrStdout(), resp.Msg)
			}
			return renderManagedArtifacts(cmd.OutOrStdout(), flags.outputUI(cmd), resp.Msg)
		},
	}
	f := cmd.Flags()
	f.StringVar(&kind, "kind", "", "artifact kind: worktree | shadow_repo | skill_projection | runtime_config | staging | snapshot")
	f.StringVar(&status, "status", "", "artifact status: active | retained | archived | cleaned | orphan")
	f.StringVar(&run, "run", "", "filter by run ID")
	f.BoolVar(&includeCleaned, "include-cleaned", false, "include cleaned artifacts")
	f.Int32Var(&limit, "limit", 0, "limit results (0 uses the daemon default)")
	return cmd
}

func renderManagedArtifacts(out io.Writer, ui terminalUI, resp *pb.ListManagedArtifactsResponse) error {
	t := uiTable{ui: ui}
	t.header("ID", ui.text("Kind", "类型"), ui.text("Status", "状态"), ui.text("Run", "任务"),
		ui.text("Size", "大小"), ui.text("Disk", "在磁盘上"), ui.text("Path", "路径"))
	for _, artifact := range resp.GetArtifacts() {
		t.row(ui.paint(dim, textCell(artifact.GetArtifactId())), enumLabel(artifact.GetKind(), artifactKindPrefix),
			ui.status(enumLabel(artifact.GetStatus(), artifactStatusPrefix)), ui.paint(dim, textCell(artifact.GetRunId())),
			fmt.Sprintf("%d B", artifact.GetSizeBytes()), ui.boolean(artifact.GetExistsOnDisk()), textCell(artifact.GetPath()))
	}
	if err := t.writeTo(out); err != nil {
		return err
	}
	if _, err := fmt.Fprintf(out, "\n%s  %d B\n%s %s\n%s %s\n",
		ui.paint(bold, ui.text("Total size", "总大小")), resp.GetTotalSizeBytes(),
		ui.paint(bold, ui.text("Scratch dir", "暂存目录")), textCell(resp.GetScratchDir()),
		ui.paint(bold, ui.text("Artifacts dir", "制品目录")), textCell(resp.GetArtifactsDir())); err != nil {
		return err
	}
	for _, warning := range resp.GetWarnings() {
		if _, err := fmt.Fprintln(out, ui.paint(yellow, ui.text("Warning:", "警告:")), textCell(warning)); err != nil {
			return err
		}
	}
	return nil
}

func newStorageSnapshotsCmd(flags *globalFlags) *cobra.Command {
	var run string
	var limit int32
	cmd := &cobra.Command{
		Use: "snapshots", Short: "List workspace snapshots", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if limit < 0 {
				return fmt.Errorf("--limit must be non-negative")
			}
			client, err := flags.daemonClient()
			if err != nil {
				return err
			}
			resp, err := client.ListWorkspaceSnapshots(cmd.Context(), connect.NewRequest(&pb.ListWorkspaceSnapshotsRequest{
				RunId: run, Limit: limit,
			}))
			if err != nil {
				return fmt.Errorf("list workspace snapshots: %w", err)
			}
			if flags.jsonOut {
				return writeProtoLine(cmd.OutOrStdout(), resp.Msg)
			}
			w := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 4, 2, ' ', 0)
			fmt.Fprintln(w, "Snapshot ID\tRun\tStorage\tBranch\tUncommitted\tSize\tSHA256\tURI")
			for _, snapshot := range resp.Msg.GetSnapshots() {
				sha := snapshot.GetSha256()
				fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%t\t%d B\t%s\t%s\n",
					snapshot.GetSnapshotId(), snapshot.GetRunId(), snapshot.GetStorageDriver(), snapshot.GetBranch(),
					snapshot.GetHasUncommitted(), snapshot.GetSizeBytes(), sha[:min(len(sha), 12)], snapshot.GetArtifactUri())
			}
			return w.Flush()
		},
	}
	cmd.Flags().StringVar(&run, "run", "", "filter by run ID")
	cmd.Flags().Int32Var(&limit, "limit", 0, "limit results (0 uses the daemon default)")
	return cmd
}

func writeSnapshotResult(cmd *cobra.Command, flags *globalFlags, snapshot *pb.WorkspaceSnapshotRef, path string) error {
	if snapshot == nil {
		return fmt.Errorf("daemon returned no snapshot metadata")
	}
	if flags.jsonOut {
		return writeProtoLine(cmd.OutOrStdout(), snapshot)
	}
	w := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 4, 2, ' ', 0)
	if path != "" {
		fmt.Fprintf(w, "Output\t%s\n", path)
	}
	writeSnapshotFields(w, snapshot)
	fmt.Fprintf(w, "Size\t%d B\n", snapshot.GetSizeBytes())
	return w.Flush()
}

func writeSnapshotFields(w io.Writer, snapshot *pb.WorkspaceSnapshotRef) {
	fmt.Fprintf(w, "Snapshot ID\t%s\nArtifact URI\t%s\nSHA256\t%s\n",
		snapshot.GetSnapshotId(), snapshot.GetArtifactUri(), snapshot.GetSha256())
}
