package cli

import (
	"fmt"
	"path/filepath"
	"strings"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
	"github.com/spf13/cobra"
)

func newInventoryCmd(flags *globalFlags) *cobra.Command {
	var cwd string
	cmd := &cobra.Command{Use: "inventory <runtime>", Short: "Inspect the native skill, command, server and tool catalogs", Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			client, err := flags.daemonClient()
			if err != nil {
				return err
			}
			if cwd != "" {
				cwd, err = filepath.Abs(cwd)
				if err != nil {
					return err
				}
			}
			resp, err := client.GetRuntimeInventory(cmd.Context(), connect.NewRequest(&pb.GetRuntimeInventoryRequest{RuntimeId: args[0], Cwd: cwd}))
			if err != nil {
				return fmt.Errorf("runtime inventory: %w", err)
			}
			inv := resp.Msg.GetInventory()
			if inv == nil {
				return fmt.Errorf("daemon returned no inventory")
			}
			if flags.jsonOut {
				return writeProtoLine(cmd.OutOrStdout(), inv)
			}
			ui := flags.outputUI(cmd)
			t := uiTable{ui: ui}
			t.header(ui.text("SECTION", "类别"), ui.text("STATE", "状态"), ui.text("NAME", "名称"), ui.text("SERVER", "服务"), ui.text("VERSION", "版本"))
			for _, part := range []struct {
				name string
				s    *pb.InventorySection
			}{{"skills", inv.Skills}, {"commands", inv.Commands}, {"mcp_servers", inv.McpServers}, {"tools", inv.Tools}} {
				label := strings.TrimPrefix(part.s.GetState().String(), "INVENTORY_STATE_")
				if len(part.s.GetEntries()) == 0 {
					t.row(part.name, label, "-", "-", "-")
				}
				for _, e := range part.s.GetEntries() {
					t.row(part.name, label, textCell(e.GetName()), textCell(e.GetServer()), textCell(e.GetVersion()))
				}
			}
			return t.writeTo(cmd.OutOrStdout())
		}}
	cmd.Flags().StringVar(&cwd, "workdir", "", "trusted directory to inspect (default: isolated empty directory)")
	return cmd
}
