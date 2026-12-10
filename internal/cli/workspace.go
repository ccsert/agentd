package cli

import (
	"fmt"
	"io"
	"os"
	"strings"
	"text/tabwriter"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
	"github.com/spf13/cobra"
)

func newWorkspaceCleanupCmd(flags *globalFlags) *cobra.Command {
	var deleteBranch, force bool
	var snapshotBeforeCleanup bool
	var upload snapshotUploadOptions
	cmd := &cobra.Command{
		Use: "workspace-cleanup <run_id>", Short: "Clean up a terminal run's managed worktree", Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			transfer, err := upload.transfer()
			if err != nil {
				return err
			}
			client, err := flags.daemonClient()
			if err != nil {
				return err
			}
			resp, err := client.CleanupRunWorkspace(cmd.Context(), connect.NewRequest(&agentdv1.CleanupRunWorkspaceRequest{
				RunId: args[0], DeleteBranch: deleteBranch, Force: force,
				SnapshotBeforeCleanup: snapshotBeforeCleanup, SnapshotTransfer: transfer, StorageDriver: upload.driver,
			}))
			if err != nil {
				return fmt.Errorf("clean up run workspace: %w", err)
			}
			out := cmd.OutOrStdout()
			if flags.jsonOut {
				return writeProtoLine(out, resp.Msg)
			}
			w := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
			fmt.Fprintf(w, "Cleaned\t%t\nBranch deleted\t%t\nMessage\t%s\n",
				resp.Msg.GetCleaned(), resp.Msg.GetBranchDeleted(), resp.Msg.GetMessage())
			if snapshot := resp.Msg.GetSnapshot(); snapshot != nil {
				writeSnapshotFields(w, snapshot)
			}
			return w.Flush()
		},
	}
	cmd.Flags().BoolVar(&deleteBranch, "delete-branch", false, "also delete the managed branch")
	cmd.Flags().BoolVar(&force, "force", false, "allow removal of a dirty managed worktree")
	cmd.Flags().BoolVar(&snapshotBeforeCleanup, "snapshot", false, "snapshot the workspace before cleanup")
	upload.bind(cmd)
	return cmd
}

func newDiffCmd(flags *globalFlags) *cobra.Command {
	var patch bool
	var maxPatchBytes int32
	cmd := &cobra.Command{
		Use: "diff <run_id>", Short: "Show workspace changes for a run", Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			client, err := flags.daemonClient()
			if err != nil {
				return err
			}
			resp, err := client.GetRunDiff(cmd.Context(), connect.NewRequest(&agentdv1.GetRunDiffRequest{
				RunId: args[0], IncludePatch: patch, MaxPatchBytes: maxPatchBytes,
			}))
			if err != nil {
				return fmt.Errorf("get run diff: %w", err)
			}
			out := cmd.OutOrStdout()
			if flags.jsonOut {
				return writeProtoLine(out, resp.Msg)
			}
			return writeDiff(out, flags.outputUI(cmd), resp.Msg, patch)
		},
	}
	cmd.Flags().BoolVar(&patch, "patch", false, "include the unified diff")
	cmd.Flags().Int32Var(&maxPatchBytes, "max-patch-bytes", 0, "maximum patch size in bytes (0 uses the daemon default)")
	return cmd
}

func writeDiff(out io.Writer, ui terminalUI, diff *agentdv1.GetRunDiffResponse, patch bool) error {
	t := uiTable{ui: ui}
	t.header(ui.text("BRANCH", "分支"), ui.text("BASE SHA", "基础 SHA"), "HEAD SHA", ui.text("SHADOW", "影子仓库"), ui.text("DIRTY", "有未提交更改"))
	t.row(textCell(diff.GetBranch()), ui.paint(dim, textCell(diff.GetBaseSha())), ui.paint(dim, textCell(diff.GetHeadSha())),
		ui.boolean(diff.GetShadowGit()), ui.dirty(diff.GetDirty()))
	t.row()
	if err := t.writeTo(out); err != nil {
		return err
	}
	files := uiTable{ui: ui}
	files.header(ui.text("STATUS", "状态"), ui.text("ADDITIONS", "新增行"), ui.text("DELETIONS", "删除行"), ui.text("PATH", "路径"))
	for _, file := range diff.GetFiles() {
		files.row(textCell(file.GetStatus()), fmt.Sprintf("%d", file.GetAdditions()), fmt.Sprintf("%d", file.GetDeletions()), fmt.Sprintf("%q", file.GetPath()))
	}
	if err := files.writeTo(out); err != nil {
		return err
	}
	if patch && diff.GetPatch() != "" {
		if _, err := fmt.Fprintln(out, "\n"+strings.TrimSuffix(plainTerminalText(diff.GetPatch()), "\n")); err != nil {
			return err
		}
	}
	if patch && diff.GetPatchTruncated() {
		_, err := fmt.Fprintln(out, ui.paint(yellow, ui.text("[patch truncated]", "[补丁已截断]")))
		return err
	}
	return nil
}

func newMergeCheckCmd(flags *globalFlags) *cobra.Command {
	var base string
	var apply bool
	cmd := &cobra.Command{
		Use: "merge-check <run_id>...", Short: "Check whether run workspaces merge cleanly", Args: cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			client, err := flags.daemonClient()
			if err != nil {
				return err
			}
			resp, err := client.CheckMergeWorkspaces(cmd.Context(), connect.NewRequest(&agentdv1.CheckMergeWorkspacesRequest{
				RunIds: args, TargetBaseRef: base, ApplyToLocalPath: apply,
			}))
			if err != nil {
				return fmt.Errorf("check workspace merge: %w", err)
			}
			if flags.jsonOut {
				err = writeProtoLine(cmd.OutOrStdout(), resp.Msg)
			} else {
				err = writeMergeCheck(cmd.OutOrStdout(), flags.outputUI(cmd), resp.Msg)
			}
			if err != nil {
				return err
			}
			if apply && !resp.Msg.GetApplied() {
				return fmt.Errorf("workspace merge was not applied")
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&base, "base", "", "target base ref")
	cmd.Flags().BoolVar(&apply, "apply", false, "apply a clean merge to the original local path")
	return cmd
}

func writeMergeCheck(out io.Writer, ui terminalUI, report *agentdv1.CheckMergeWorkspacesResponse) error {
	t := uiTable{ui: ui}
	t.header(ui.text("CLEAN", "无冲突"), ui.text("MERGED TREE SHA", "合并树 SHA"), ui.text("APPLIED", "已应用"))
	clean := ui.boolean(report.GetClean())
	if !report.GetClean() && ui.color {
		clean = ui.paint(red, "✖ "+ui.text("false", "有冲突"))
	}
	t.row(clean, ui.paint(dim, textCell(report.GetMergedTreeSha())), ui.boolean(report.GetApplied()))
	if err := t.writeTo(out); err != nil {
		return err
	}
	return writeMergeDetails(out, ui, report.GetChangedFiles(), report.GetConflictFiles(), report.GetConflicts(), report.GetMessage())
}

func writeMergeDetails(out io.Writer, ui terminalUI, changedFiles, conflictFiles []string, conflicts []*agentdv1.MergeConflictDetail, message string) error {
	t := uiTable{ui: ui}
	for _, path := range changedFiles {
		t.row(ui.text("CHANGED", "变更"), fmt.Sprintf("%q", path))
	}
	label := ui.paint(red, ui.text("CONFLICT", "冲突"))
	if len(conflicts) == 0 {
		for _, path := range conflictFiles {
			t.row(label, fmt.Sprintf("%q", path))
		}
	}
	for _, conflict := range conflicts {
		t.row(label, fmt.Sprintf("%q", conflict.GetPath()), fmt.Sprintf("%q", conflict.GetReason()))
	}
	if message != "" {
		t.row(textCell(message))
	}
	return t.writeTo(out)
}

func newSiblingsCmd(flags *globalFlags) *cobra.Command {
	var runID, group string
	var limit int32
	cmd := &cobra.Command{
		Use: "siblings", Short: "List runs in the same workspace group", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			client, err := flags.daemonClient()
			if err != nil {
				return err
			}
			resp, err := client.ListSiblingRuns(cmd.Context(), connect.NewRequest(&agentdv1.ListSiblingRunsRequest{
				RunId: runID, WorkspaceGroup: group, Limit: limit,
			}))
			if err != nil {
				return fmt.Errorf("list sibling runs: %w", err)
			}
			out := cmd.OutOrStdout()
			if flags.jsonOut {
				return writeProtoLine(out, resp.Msg)
			}
			ui := flags.outputUI(cmd)
			t := uiTable{ui: ui}
			t.header(ui.text("RUN_ID", "任务 ID"), ui.text("RUNTIME", "运行时"), ui.text("STATE", "状态"),
				ui.text("COLLAB", "协作模式"), ui.text("BRANCH", "分支"), ui.text("SHADOW", "影子仓库"), ui.text("SUMMARY", "摘要"))
			for _, run := range resp.Msg.GetSiblings() {
				t.row(ui.paint(dim, textCell(run.GetRunId())), textCell(run.GetRuntimeId()),
					ui.status(strings.TrimPrefix(run.GetState().String(), statePrefix)),
					strings.TrimPrefix(run.GetCollaborationMode().String(), collaborationPrefix),
					textCell(run.GetBranch()), ui.boolean(run.GetShadowGit()),
					textCell(strings.Join(strings.Fields(run.GetFinalSummary()), " ")))
			}
			return t.writeTo(out)
		},
	}
	cmd.Flags().StringVar(&runID, "run-id", os.Getenv("AGENTD_RUN_ID"), "reference run ID (defaults to AGENTD_RUN_ID)")
	cmd.Flags().StringVar(&group, "group", os.Getenv("AGENTD_WORKSPACE_GROUP"), "workspace group (defaults to AGENTD_WORKSPACE_GROUP)")
	cmd.Flags().Int32Var(&limit, "limit", 20, "maximum number of sibling runs")
	return cmd
}
