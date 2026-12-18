package cli

import (
	"encoding/json"
	"fmt"
	"strings"

	"agentd.dev/agentd/internal/app"
	"agentd.dev/agentd/internal/config"
	"github.com/spf13/cobra"
)

func newConnectCmd(flags *globalFlags) *cobra.Command {
	var (
		enrollToken        string
		machineToken       string
		heartbeatOnly      bool
		skipVerify         bool
		displayName        string
		trustTier          string
		localSyncMode      string
		remoteDispatchMode string
		labels             []string
		probeLevel         string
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
			if cmd.Flags().Changed("probe-level") && strings.TrimSpace(probeLevel) == "" {
				return fmt.Errorf("invalid --probe-level %q (want none, local, account, or models)", probeLevel)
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
				HeartbeatOnly:      heartbeatOnly,
				DisplayName:        displayName,
				TrustTier:          trustTier,
				LocalSyncMode:      localSyncMode,
				RemoteDispatchMode: remoteDispatchMode,
				Labels:             parsedLabels,
				ProbeLevel:         probeLevel,
			})
			if err != nil {
				return err
			}
			report := inspectConnectedDaemon(cmd.Context(), flags, cfg, res)
			if installService {
				action, err := activateConnectedService(cmd.Context(), flags, report, cmd.OutOrStdout())
				if err != nil {
					return fmt.Errorf("binding saved, activate OS service: %w", err)
				}
				report.ServiceAction = action
				if action == "restarted" {
					report.DaemonRestartRequired = false
					// The observed probe level belonged to the previous process.
					report.DaemonHeartbeatProbeLevel = ""
				}
				if action == "restarted" || action == "installed" || action == "started" {
					report.DaemonStartCommand = ""
				}
			}
			if flags.jsonOut {
				enc := json.NewEncoder(cmd.OutOrStdout())
				enc.SetIndent("", "  ")
				return enc.Encode(report)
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
			if res.HeartbeatOnly {
				t.field(ui.text("Connection mode", "连接模式"), "heartbeat_only")
			}
			if report.HeartbeatProbeLevel != "" {
				t.field(ui.text("Profile heartbeat probe", "配置档心跳探测级别"), report.HeartbeatProbeLevel)
			}
			if report.DaemonHeartbeatProbeLevel != "" {
				t.field(ui.text("Running heartbeat probe", "当前守护进程心跳探测级别"), report.DaemonHeartbeatProbeLevel)
			}
			if res.BundleVersion != "" {
				t.field(ui.text("capability_bundle:", "能力包版本"), textCell(res.BundleVersion))
			}
			if report.ServiceAction != "" {
				t.field(ui.text("os_service:", "后台服务"), textCell(report.ServiceAction))
			}
			daemonCommand := report.DaemonStartCommand
			switch {
			case report.DaemonRestartRequired:
				t.field(ui.paint(yellow, ui.text("RESTART REQUIRED", "需要重启守护进程")),
					fmt.Sprintf(ui.text("Restart the current daemon to load this binding. Foreground command: %s", "重启当前守护进程以加载新绑定。前台启动命令：%s"), daemonCommand))
				if report.DaemonEndpoint != "" {
					t.field(ui.text("running daemon endpoint:", "当前守护进程的控制面地址"), textCell(report.DaemonEndpoint))
				}
			case !report.DaemonRunning && report.ServiceAction == "":
				t.field(ui.text("next step:", "下一步"), fmt.Sprintf(ui.text("Start the daemon: %s", "启动守护进程：%s"), daemonCommand))
			}
			return t.writeTo(cmd.OutOrStdout())
		},
	}

	cmd.Flags().StringVar(&enrollToken, "enroll-token", "", "one-time enrollment token issued by the control plane")
	cmd.Flags().StringVar(&machineToken, "machine-token", "", "pre-issued long-lived control-plane machine Bearer token")
	cmd.Flags().BoolVar(&heartbeatOnly, "heartbeat-only", false, "require registration and heartbeats without dispatch or Run uploads")
	cmd.Flags().BoolVar(&skipVerify, "skip-verify", false, "bind --machine-token offline without verifying it with the control plane")
	cmd.Flags().StringVar(&displayName, "name", "", "human-friendly machine display name sent during enrollment")
	cmd.Flags().StringVar(&trustTier, "trust-tier", "", "trust tier override: personal | shared_isolated")
	cmd.Flags().StringVar(&localSyncMode, "local-sync", "", "local sync mode override: off | metadata_usage | full_redacted")
	cmd.Flags().StringVar(&remoteDispatchMode, "remote-dispatch", "", "remote dispatch mode override: disabled | isolated_only | allow_all")
	cmd.Flags().StringArrayVar(&labels, "label", nil, "machine label key=value (repeatable)")
	cmd.Flags().StringVar(&probeLevel, "probe-level", "", "heartbeat probe level: none | local | account | models")
	cmd.Flags().BoolVar(&installService, "install-service", false, "install and start or restart the agentd OS service for this profile")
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
