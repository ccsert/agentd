package cli

import (
	"fmt"
	"text/tabwriter"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
	"github.com/spf13/cobra"
)

func newStatusCmd(flags *globalFlags) *cobra.Command {
	return &cobra.Command{
		Use:          "status",
		Short:        "Show the local daemon status",
		Args:         cobra.NoArgs,
		SilenceUsage: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			client, err := flags.daemonClient()
			if err != nil {
				return err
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
