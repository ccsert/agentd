package cli

import (
	"fmt"
	"strings"
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
	"github.com/spf13/cobra"
)

func newMergeApplyCmd(flags *globalFlags) *cobra.Command {
	var tree, base, key string
	cmd := &cobra.Command{
		Use: "merge-apply <run_id>...", Short: "Apply a checked workspace merge",
		Args: cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if strings.TrimSpace(tree) == "" {
				return fmt.Errorf("--expected-tree is required")
			}
			id, err := idOrNew(key)
			if err != nil {
				return err
			}
			client, err := flags.daemonClient()
			if err != nil {
				return err
			}
			resp, err := client.ApplyWorkspaceMerge(cmd.Context(), connect.NewRequest(&pb.ApplyWorkspaceMergeRequest{
				RunIds: args, ExpectedMergedTreeSha: tree, TargetBaseRef: base, IdempotencyKey: id,
			}))
			if err != nil {
				return fmt.Errorf("apply workspace merge: %w", err)
			}
			result := resp.Msg
			if flags.jsonOut {
				err = writeProtoLine(cmd.OutOrStdout(), result)
			} else {
				ui := flags.outputUI(cmd)
				out := cmd.OutOrStdout()
				t := uiTable{ui: ui}
				t.header(ui.text("APPLIED", "已应用"), ui.text("MERGED TREE SHA", "合并树 SHA"))
				t.row(ui.boolean(result.GetApplied()), ui.paint(dim, textCell(result.GetMergedTreeSha())))
				err = t.writeTo(out)
				if err == nil {
					err = writeMergeDetails(out, ui, result.GetChangedFiles(), result.GetConflictFiles(), result.GetConflicts(), result.GetMessage())
				}
			}
			if err != nil {
				return err
			}
			if !result.GetApplied() {
				return fmt.Errorf("workspace merge was not applied")
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&tree, "expected-tree", "", "merged tree SHA from merge-check (required)")
	cmd.Flags().StringVar(&base, "base", "", "target base ref")
	cmd.Flags().StringVar(&key, "idempotency-key", "", "retry key (default: generated UUIDv7)")
	_ = cmd.MarkFlagRequired("expected-tree")
	return cmd
}

func newGCCmd(flags *globalFlags) *cobra.Command {
	var age time.Duration
	var dryRun, prune bool
	cmd := &cobra.Command{
		Use: "gc", Short: "Collect expired runs, worktrees, and caches", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if age < 0 || age%time.Second != 0 {
				return fmt.Errorf("--older-than must be a non-negative whole number of seconds")
			}
			client, err := flags.daemonClient()
			if err != nil {
				return err
			}
			resp, err := client.RunGC(cmd.Context(), connect.NewRequest(&pb.RunGCRequest{
				OlderThanSeconds: int64(age / time.Second), DryRun: dryRun, PruneWorktrees: prune,
			}))
			if err != nil {
				return fmt.Errorf("run GC: %w", err)
			}
			result := resp.Msg
			if flags.jsonOut {
				return writeProtoLine(cmd.OutOrStdout(), result)
			}
			ui := flags.outputUI(cmd)
			out := cmd.OutOrStdout()
			t := uiTable{ui: ui}
			t.header(ui.text("DRY RUN", "预览"), ui.text("RUNS", "任务"), ui.text("RECORDS", "记录"),
				ui.text("WORKTREES", "工作树"), ui.text("PRUNED REPO CACHES", "清理的仓库缓存"),
				ui.text("PRUNED SKILL CACHES", "清理的技能缓存"), ui.text("BYTES", "字节数"))
			t.row(ui.boolean(dryRun), fmt.Sprintf("%d", result.GetDeletedRuns()), fmt.Sprintf("%d", result.GetDeletedRecords()),
				fmt.Sprintf("%d", result.GetPrunedWorktrees()), fmt.Sprintf("%d", result.GetPrunedRepoCaches()),
				fmt.Sprintf("%d", result.GetPrunedSkillCaches()), fmt.Sprintf("%d", result.GetFreedBytes()))
			if err := t.writeTo(out); err != nil {
				return err
			}
			for _, warning := range result.GetWarnings() {
				if _, err := fmt.Fprintf(out, "%s  %q\n", ui.paint(yellow, ui.text("WARNING", "警告")), warning); err != nil {
					return err
				}
			}
			return nil
		},
	}
	cmd.Flags().DurationVar(&age, "older-than", 0, "minimum run age (0 uses the daemon default)")
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "preview garbage collection")
	cmd.Flags().BoolVar(&prune, "prune-worktrees", true, "prune eligible worktrees")
	return cmd
}
