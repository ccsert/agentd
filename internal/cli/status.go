package cli

import (
	"fmt"
	"strings"
	"text/tabwriter"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
	"github.com/spf13/cobra"
)

func newStatusCmd(flags *globalFlags) *cobra.Command {
	return &cobra.Command{
		Use:          "status [run_id]",
		Short:        "Show the local daemon or run status",
		Args:         cobra.MaximumNArgs(1),
		SilenceUsage: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			client, err := flags.daemonClient()
			if err != nil {
				return err
			}
			if len(args) == 1 {
				resp, err := client.GetRun(cmd.Context(), connect.NewRequest(&agentdv1.GetRunRequest{RunId: args[0]}))
				if err != nil {
					return fmt.Errorf("get run status: %w", err)
				}
				if flags.jsonOut {
					return writeProtoLine(cmd.OutOrStdout(), resp.Msg)
				}
				w := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 4, 2, ' ', 0)
				writeRunStatus(w, resp.Msg)
				return w.Flush()
			}
			resp, err := client.GetStatus(cmd.Context(), connect.NewRequest(&agentdv1.GetStatusRequest{}))
			if err != nil {
				return fmt.Errorf("get daemon status: %w", err)
			}
			if flags.jsonOut {
				return writeProtoLine(cmd.OutOrStdout(), resp.Msg)
			}

			machine := resp.Msg.GetMachine()
			out := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 4, 2, ' ', 0)
			control := "disconnected"
			if resp.Msg.GetConnectedToControlPlane() {
				control = "connected"
			}
			if endpoint := resp.Msg.GetControlPlaneEndpoint(); endpoint != "" {
				control += " (" + endpoint + ")"
			}
			if _, err := fmt.Fprintf(out, "Machine\t%s\nProfile\t%s\nVersion\t%s\nControl plane\t%s\nActive runs\t%d\n",
				machine.GetMachineId(), machine.GetProfileName(), machine.GetAgentdVersion(), control, resp.Msg.GetActiveRunCount()); err != nil {
				return err
			}
			var installed bool
			for _, rt := range machine.GetRuntimes() {
				if rt.GetInstalled() {
					installed = true
					if _, err := fmt.Fprintf(out, "Runtime\t%s %s\n", rt.GetRuntimeId(), rt.GetVersion()); err != nil {
						return err
					}
				}
			}
			if !installed {
				if _, err := fmt.Fprintln(out, "Installed runtimes\tnone"); err != nil {
					return err
				}
			}
			return out.Flush()
		},
	}
}

func writeRunStatus(w *tabwriter.Writer, run *agentdv1.GetRunResponse) {
	fmt.Fprintf(w, "Run\t%s\nRuntime\t%s\nState\t%s\n", run.GetRunId(), run.GetRuntimeId(), run.GetState())
	if dir := run.GetResolvedWorkdir(); dir != "" {
		fmt.Fprintf(w, "Resolved workdir\t%s\n", dir)
	}
	workspace := run.GetWorkspaceSummary()
	policy := workspace.GetCleanupPolicy()
	if workspace.GetMode() == agentdv1.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE || workspace.GetManagedWorktree() {
		fmt.Fprintf(w, "Managed worktree\t%t\n", workspace.GetManagedWorktree())
	}
	if policy != agentdv1.WorktreeCleanupPolicy_WORKTREE_CLEANUP_POLICY_UNSPECIFIED {
		fmt.Fprintf(w, "Cleanup policy\t%s\n", strings.ToLower(strings.TrimPrefix(policy.String(), "WORKTREE_CLEANUP_POLICY_")))
	}
	if diff := workspace.GetDiffStats(); diff != nil {
		fmt.Fprintf(w, "Diff stats\t%d files, +%d/-%d, dirty=%t\n",
			diff.GetFilesChanged(), diff.GetAdditions(), diff.GetDeletions(), diff.GetDirty())
	}
	if skills := run.GetAppliedSkills(); len(skills) > 0 {
		names := make([]string, 0, len(skills))
		for _, skill := range skills {
			names = append(names, skill.GetName())
		}
		fmt.Fprintf(w, "Applied skills\t%d (%s)\n", len(skills), strings.Join(names, ", "))
	}
	if result := run.GetStructuredOutput(); result.GetValidated() {
		status := "valid"
		if !result.GetValid() {
			status = "invalid"
			if detail := result.GetValidationError(); detail != "" {
				status += " (" + detail + ")"
			}
		}
		fmt.Fprintf(w, "Structured output\t%s\n", status)
	}
	if handoff := run.GetRecoveryHandoff(); handoff != nil {
		class := strings.ToLower(strings.TrimPrefix(handoff.GetClassification().String(), "RECOVERY_CLASSIFICATION_"))
		fmt.Fprintf(w, "Recovery handoff\t%s\n", class)
		if recommendation := handoff.GetRecommendation(); recommendation != "" {
			fmt.Fprintf(w, "Recommendation\t%s\n", recommendation)
		}
	}
}
