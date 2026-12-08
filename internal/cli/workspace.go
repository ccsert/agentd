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
		Use: "workspace-cleanup <run_id>", Short: "Clean up a terminal run's managed worktree", Args: cobra.ExactArgs(1), SilenceUsage: true,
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
		Use: "diff <run_id>", Short: "Show workspace changes for a run", Args: cobra.ExactArgs(1), SilenceUsage: true,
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
			return writeDiff(out, resp.Msg, patch)
		},
	}
	cmd.Flags().BoolVar(&patch, "patch", false, "include the unified diff")
	cmd.Flags().Int32Var(&maxPatchBytes, "max-patch-bytes", 0, "maximum patch size in bytes (0 uses the daemon default)")
	return cmd
}

func writeDiff(out io.Writer, diff *agentdv1.GetRunDiffResponse, patch bool) error {
	w := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	fmt.Fprintln(w, "BRANCH\tBASE SHA\tHEAD SHA\tSHADOW\tDIRTY")
	fmt.Fprintf(w, "%s\t%s\t%s\t%t\t%t\n", diff.GetBranch(), diff.GetBaseSha(), diff.GetHeadSha(), diff.GetShadowGit(), diff.GetDirty())
	fmt.Fprintln(w)
	fmt.Fprintln(w, "STATUS\tADDITIONS\tDELETIONS\tPATH")
	for _, file := range diff.GetFiles() {
		fmt.Fprintf(w, "%s\t%d\t%d\t%q\n", file.GetStatus(), file.GetAdditions(), file.GetDeletions(), file.GetPath())
	}
	if err := w.Flush(); err != nil {
		return err
	}
	if patch && diff.GetPatch() != "" {
		if _, err := fmt.Fprintln(out, "\n"+strings.TrimSuffix(diff.GetPatch(), "\n")); err != nil {
			return err
		}
	}
	if patch && diff.GetPatchTruncated() {
		_, err := fmt.Fprintln(out, "[patch truncated]")
		return err
	}
	return nil
}

func newMergeCheckCmd(flags *globalFlags) *cobra.Command {
	var base string
	var apply bool
	cmd := &cobra.Command{
		Use: "merge-check <run_id>...", Short: "Check whether run workspaces merge cleanly", Args: cobra.MinimumNArgs(1), SilenceUsage: true,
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
				err = writeMergeCheck(cmd.OutOrStdout(), resp.Msg)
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

func writeMergeCheck(out io.Writer, report *agentdv1.CheckMergeWorkspacesResponse) error {
	w := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	fmt.Fprintln(w, "CLEAN\tMERGED TREE SHA\tAPPLIED")
	fmt.Fprintf(w, "%t\t%s\t%t\n", report.GetClean(), report.GetMergedTreeSha(), report.GetApplied())
	writeMergeDetails(w, report.GetChangedFiles(), report.GetConflictFiles(), report.GetConflicts(), report.GetMessage())
	return w.Flush()
}

func writeMergeDetails(w io.Writer, changedFiles, conflictFiles []string, conflicts []*agentdv1.MergeConflictDetail, message string) {
	for _, path := range changedFiles {
		fmt.Fprintf(w, "CHANGED\t%q\n", path)
	}
	if len(conflicts) == 0 {
		for _, path := range conflictFiles {
			fmt.Fprintf(w, "CONFLICT\t%q\n", path)
		}
	}
	for _, conflict := range conflicts {
		fmt.Fprintf(w, "CONFLICT\t%q\t%q\n", conflict.GetPath(), conflict.GetReason())
	}
	if message != "" {
		fmt.Fprintln(w, message)
	}
}

func newSiblingsCmd(flags *globalFlags) *cobra.Command {
	var runID, group string
	var limit int32
	cmd := &cobra.Command{
		Use: "siblings", Short: "List runs in the same workspace group", Args: cobra.NoArgs, SilenceUsage: true,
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
			w := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
			fmt.Fprintln(w, "RUN_ID\tRUNTIME\tSTATE\tCOLLAB\tBRANCH\tSHADOW\tSUMMARY")
			for _, run := range resp.Msg.GetSiblings() {
				fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%t\t%s\n", run.GetRunId(), run.GetRuntimeId(),
					strings.TrimPrefix(run.GetState().String(), statePrefix),
					strings.TrimPrefix(run.GetCollaborationMode().String(), collaborationPrefix),
					run.GetBranch(), run.GetShadowGit(), strings.Join(strings.Fields(run.GetFinalSummary()), " "))
			}
			return w.Flush()
		},
	}
	cmd.Flags().StringVar(&runID, "run-id", os.Getenv("AGENTD_RUN_ID"), "reference run ID (defaults to AGENTD_RUN_ID)")
	cmd.Flags().StringVar(&group, "group", os.Getenv("AGENTD_WORKSPACE_GROUP"), "workspace group (defaults to AGENTD_WORKSPACE_GROUP)")
	cmd.Flags().Int32Var(&limit, "limit", 20, "maximum number of sibling runs")
	return cmd
}
