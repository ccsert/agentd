package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"agentd.dev/agentd/internal/app"
	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/service"
	"github.com/spf13/cobra"
)

func newConnectCmd(flags *globalFlags) *cobra.Command {
	var (
		enrollToken        string
		machineToken       string
		skipVerify         bool
		displayName        string
		trustTier          string
		localSyncMode      string
		remoteDispatchMode string
		labels             []string
		installService     bool
	)

	cmd := &cobra.Command{
		Use:   "connect <control-plane-url>",
		Short: "Enroll or bind this profile to a remote control plane in one step",
		Long: "Enrolls this machine via ControlPlaneService.EnrollMachine (with --enroll-token) " +
			"or binds an existing long-lived credential (--machine-token), storing secrets in " +
			"the OS credential store / 0600 file and writing non-secret settings to config.yaml.",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := config.Load(flags.profile, flags.configPath)
			if err != nil {
				return err
			}
			parsedLabels, err := parseKeyValues(labels)
			if err != nil {
				return err
			}
			res, err := app.ConnectProfile(cmd.Context(), cfg, app.ConnectOptions{
				Endpoint:           args[0],
				ConfigPath:         flags.configPath,
				EnrollToken:        enrollToken,
				MachineToken:       machineToken,
				SkipVerify:         skipVerify,
				DisplayName:        displayName,
				TrustTier:          trustTier,
				LocalSyncMode:      localSyncMode,
				RemoteDispatchMode: remoteDispatchMode,
				Labels:             parsedLabels,
			})
			if err != nil {
				return err
			}
			if installService {
				cfgPath, pathErr := installConfigPath(flags.profile, flags.configPath)
				if pathErr != nil {
					return pathErr
				}
				svc, svcErr := service.New(flags.profile, cfgPath, func(ctx context.Context) error {
					return runDaemon(ctx, flags, false, "", false, cmd.OutOrStdout())
				})
				if svcErr != nil {
					return svcErr
				}
				if err := svc.Install(); err != nil {
					return err
				}
			}
			if flags.jsonOut {
				enc := json.NewEncoder(cmd.OutOrStdout())
				enc.SetIndent("", "  ")
				return enc.Encode(res)
			}
			ui := flags.outputUI(cmd)
			mode := ui.text("direct token binding", "直接绑定机器令牌")
			if res.EnrolledViaRPC {
				mode = "EnrollMachine RPC"
			}
			t := uiTable{ui: ui}
			t.row(ui.status("connected") + fmt.Sprintf(ui.text(" profile %q (%s)", "配置档 %q（%s）"), res.Profile, mode))
			t.field(ui.text("machine_id:", "机器 ID"), ui.paint(dim, textCell(res.MachineID)))
			t.field(ui.text("endpoint:", "控制面地址"), textCell(res.Endpoint))
			t.field(ui.text("config:", "配置文件"), textCell(res.ConfigPath))
			t.field(ui.text("local_sync_mode:", "本地同步模式"), textCell(res.LocalSyncMode))
			t.field(ui.text("remote_dispatch_mode:", "远程派发模式"), textCell(res.RemoteDispatchMode))
			if res.BundleVersion != "" {
				t.field(ui.text("capability_bundle:", "能力包版本"), textCell(res.BundleVersion))
			}
			if installService {
				t.field(ui.text("os_service:", "后台服务"), ui.status("installed"))
			}
			return t.writeTo(cmd.OutOrStdout())
		},
	}

	cmd.Flags().StringVar(&enrollToken, "enroll-token", "", "one-time enrollment token issued by the control plane")
	cmd.Flags().StringVar(&machineToken, "machine-token", "", "pre-issued long-lived control-plane machine Bearer token")
	cmd.Flags().BoolVar(&skipVerify, "skip-verify", false, "bind --machine-token offline without verifying it with the control plane")
	cmd.Flags().StringVar(&displayName, "name", "", "human-friendly machine display name sent during enrollment")
	cmd.Flags().StringVar(&trustTier, "trust-tier", "", "trust tier override: personal | shared_isolated")
	cmd.Flags().StringVar(&localSyncMode, "local-sync", "", "local sync mode override: off | metadata_usage | full_redacted")
	cmd.Flags().StringVar(&remoteDispatchMode, "remote-dispatch", "", "remote dispatch mode override: disabled | isolated_only | allow_all")
	cmd.Flags().StringArrayVar(&labels, "label", nil, "machine label key=value (repeatable)")
	cmd.Flags().BoolVar(&installService, "install-service", false, "also install the agentd OS background service for this profile")
	return cmd
}

type disconnectResult struct {
	Profile      string `json:"profile"`
	Disconnected bool   `json:"disconnected"`
	KeptConfig   bool   `json:"kept_config"`
}

func newDisconnectCmd(flags *globalFlags) *cobra.Command {
	var keepConfig bool
	cmd := &cobra.Command{
		Use:   "disconnect",
		Short: "Disconnect this profile from its control plane and delete the stored token",
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := config.Load(flags.profile, flags.configPath)
			if err != nil {
				return err
			}
			if err := app.DisconnectProfile(cfg, flags.configPath, keepConfig); err != nil {
				return err
			}
			if flags.jsonOut {
				return json.NewEncoder(cmd.OutOrStdout()).Encode(disconnectResult{
					Profile:      cfg.Profile,
					Disconnected: true,
					KeptConfig:   keepConfig,
				})
			}
			ui := flags.outputUI(cmd)
			_, err = fmt.Fprintf(cmd.OutOrStdout(), "%s"+ui.text(" profile %q from control plane\n", "配置档 %q 与控制面的连接\n"), ui.status("disconnected"), cfg.Profile)
			return err
		},
	}
	cmd.Flags().BoolVar(&keepConfig, "keep-config", false, "keep control_plane_endpoint in config.yaml and only delete the stored token")
	return cmd
}

func parseKeyValues(items []string) (map[string]string, error) {
	if len(items) == 0 {
		return nil, nil
	}
	out := make(map[string]string, len(items))
	for _, raw := range items {
		k, v, ok := strings.Cut(raw, "=")
		k = strings.TrimSpace(k)
		if !ok || k == "" {
			return nil, fmt.Errorf("invalid label %q: expected key=value", raw)
		}
		out[k] = strings.TrimSpace(v)
	}
	return out, nil
}
