package cli

import (
	"encoding/json"
	"fmt"
	"strings"

	"agentd.dev/agentd/internal/config"
	"github.com/spf13/cobra"
)

func newInitCmd(flags *globalFlags) *cobra.Command {
	var mode, endpoint string
	cmd := &cobra.Command{
		Use:   "init",
		Short: "Initialize a local or control-plane profile",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			switch mode {
			case "local":
				if endpoint != "" {
					return fmt.Errorf("--endpoint requires --mode control-plane")
				}
			case "control-plane":
				if strings.TrimSpace(endpoint) == "" {
					return fmt.Errorf("--mode control-plane requires --endpoint")
				}
			default:
				return fmt.Errorf("invalid --mode %q (want local or control-plane)", mode)
			}
			cfg, path, err := config.InitializeProfile(flags.profile, flags.configPath, endpoint)
			if err != nil {
				return err
			}
			ui := flags.outputUI(cmd)
			instructions := []string{
				ui.text("Start the daemon with agentd daemon run using the same --profile and --config selections.",
					"使用相同的 --profile 和 --config 运行 agentd daemon run。"),
				ui.text("The daemon creates its local Bearer token on first start. Local CLI clients read the Profile token automatically. SDK callers can read the token file or set AGENTD_LOCAL_TOKEN for the CLI.",
					"守护进程首次启动时生成本机 Bearer 令牌。CLI 默认读取配置档令牌。SDK 可读取令牌文件，也可通过 AGENTD_LOCAL_TOKEN 为 CLI 提供令牌。"),
			}
			if mode == "control-plane" {
				instructions = append(instructions, ui.text(
					"Use agentd connect <endpoint> --enroll-token \"$AGENTD_ENROLL_TOKEN\" or --machine-token \"$AGENTD_MACHINE_TOKEN\" with the same profile. Supply the variables in your shell from the control plane's issued credentials.",
					"使用相同配置档运行 agentd connect <endpoint> --enroll-token \"$AGENTD_ENROLL_TOKEN\"，或使用 --machine-token \"$AGENTD_MACHINE_TOKEN\"。在 shell 中为对应变量提供控制面签发的令牌。"))
			}
			if flags.jsonOut {
				return json.NewEncoder(cmd.OutOrStdout()).Encode(struct {
					Profile      string   `json:"profile"`
					Mode         string   `json:"mode"`
					Config       string   `json:"config_path"`
					TokenFile    string   `json:"local_token_file"`
					Instructions []string `json:"instructions"`
				}{cfg.Profile, mode, path, cfg.LocalTokenPath(), instructions})
			}
			fmt.Fprintf(cmd.OutOrStdout(), ui.text("Profile %s created at %s\nLocal token file %s\n", "已创建配置档 %s，文件 %s\n本机令牌文件 %s\n"), cfg.Profile, path, cfg.LocalTokenPath())
			_, err = fmt.Fprintln(cmd.OutOrStdout(), strings.Join(instructions, "\n"))
			return err
		},
	}
	cmd.Flags().StringVar(&mode, "mode", "local", "profile scenario: local | control-plane")
	cmd.Flags().StringVar(&endpoint, "endpoint", "", "control-plane HTTP(S) endpoint for initialization")
	return cmd
}
