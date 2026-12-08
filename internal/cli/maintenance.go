package cli

import (
	"fmt"
	"strings"
	"text/tabwriter"
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
	"github.com/spf13/cobra"
)

func newMergeApplyCmd(flags *globalFlags) *cobra.Command {
	var tree, base, key string
	cmd := &cobra.Command{
		Use: "merge-apply <run_id>...", Short: "Apply a checked workspace merge",
		Args: cobra.MinimumNArgs(1), SilenceUsage: true,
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
				w := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 4, 2, ' ', 0)
				fmt.Fprintln(w, "APPLIED\tMERGED TREE SHA")
				fmt.Fprintf(w, "%t\t%s\n", result.GetApplied(), result.GetMergedTreeSha())
				writeMergeDetails(w, result.GetChangedFiles(), result.GetConflictFiles(), result.GetConflicts(), result.GetMessage())
				err = w.Flush()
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
		Use: "gc", Short: "Collect expired runs, worktrees, and caches", Args: cobra.NoArgs, SilenceUsage: true,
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
			w := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 4, 2, ' ', 0)
			fmt.Fprintln(w, "DRY RUN\tRUNS\tRECORDS\tWORKTREES\tPRUNED REPO CACHES\tPRUNED SKILL CACHES\tBYTES")
			fmt.Fprintf(w, "%t\t%d\t%d\t%d\t%d\t%d\t%d\n", dryRun, result.GetDeletedRuns(), result.GetDeletedRecords(),
				result.GetPrunedWorktrees(), result.GetPrunedRepoCaches(), result.GetPrunedSkillCaches(), result.GetFreedBytes())
			for _, warning := range result.GetWarnings() {
				fmt.Fprintf(w, "WARNING\t%q\n", warning)
			}
			return w.Flush()
		},
	}
	cmd.Flags().DurationVar(&age, "older-than", 0, "minimum run age (0 uses the daemon default)")
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "preview garbage collection")
	cmd.Flags().BoolVar(&prune, "prune-worktrees", true, "prune eligible worktrees")
	return cmd
}
