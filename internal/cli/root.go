package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"agentd.dev/agentd/internal/app"
	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/service"
	"agentd.dev/agentd/internal/version"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/spf13/cobra"
)

type globalFlags struct {
	workspaceGrants   bool
	lockWait          time.Duration
	profile           string
	configPath        string
	addr              string
	token             string
	jsonOut           bool
	lang, color       string
	langSet, colorSet bool
}

// NewRootCmd builds the thin Cobra CLI delegating assembly to internal/app.
func NewRootCmd() *RootCommand {
	flags := &globalFlags{lang: "auto", color: "auto"}
	root := &cobra.Command{
		Use:           "agentd",
		SilenceErrors: true,
		SilenceUsage:  true,
		Short:         "Open universal AI Agent execution micro-kernel daemon & CLI (pure native Go)",
		Long:          "agentd connects local and shared coding-agent CLIs (Codex, Claude Code, OpenCode, ACP runtimes, and polyglot gRPC plugins) to arbitrary control planes or local SDKs.",
	}
	root.PersistentFlags().StringVar(&flags.profile, "profile", "default", "isolated profile name")
	root.PersistentFlags().StringVar(&flags.configPath, "config", "", "optional config.yaml override path")
	root.PersistentFlags().StringVar(&flags.addr, "addr", "", "daemon endpoint (host:port, HTTP(S), unix://, npipe://, or auto, defaults to AGENTD_ENDPOINT or profile)")
	root.PersistentFlags().StringVar(&flags.token, "token", "", "daemon Bearer token (defaults to AGENTD_LOCAL_TOKEN, AGENTD_RUN_TOKEN, or the local profile token)")
	root.PersistentFlags().BoolVar(&flags.jsonOut, "json", false, "output machine-readable JSON")

	root.PersistentFlags().Var(choiceFlag{&flags.lang, &flags.langSet, []string{"auto", "zh", "en"}}, "lang", "display language: auto | zh | en (AGENTD_LANG)")
	root.PersistentFlags().Var(choiceFlag{&flags.color, &flags.colorSet, []string{"auto", "always", "never"}}, "color", "terminal color: auto | always | never")

	root.AddCommand(
		newDaemonCmd(flags),
		newInitCmd(flags),
		newConnectCmd(flags),
		newDisconnectCmd(flags),
		newRuntimeCmd(flags),
		newProfileCmd(flags),
		newVersionCmd(flags),
		newMergeApplyCmd(flags),
		newGCCmd(flags),
		newPluginCmd(flags),
		newSecretCmd(flags),
		newStatusCmd(flags),
		newDiagCmd(flags),
		newDoctorCmd(flags),
		newRunCmd(flags),
		newRunsCmd(flags),
		newDiffCmd(flags),
		newWorkspaceCleanupCmd(flags),
		newWorkspacePushCmd(flags),
		newWorkspaceRestoreCmd(flags),
		newStorageCmd(flags),
		newMergeCheckCmd(flags),
		newSiblingsCmd(flags),
		newForkCmd(flags),
		newSessionsCmd(flags),
		newShareCmd(flags),
		newCapabilitiesCmd(flags),
		newEventsCmd(flags),
		newWatchCmd(flags),
		newSteerCmd(flags),
		newAbortCmd(flags),
		newCancelCmd(flags),
		newCompactCmd(flags),
		newEffortCmd(flags),
		newWithdrawCmd(flags),
		newAnswerCmd(flags),
		newChatCmd(flags),
	)
	configureHelp(root, flags)
	silenceRuntimeUsage(root)
	return &RootCommand{root, flags}
}

// Cobra performs argument, required-flag, and flag-group validation before RunE.
func silenceRuntimeUsage(cmd *cobra.Command) {
	if run := cmd.RunE; run != nil {
		cmd.RunE = func(cmd *cobra.Command, args []string) error {
			err := run(cmd, args)
			cmd.SilenceUsage = err != nil
			return err
		}
	}
	for _, child := range cmd.Commands() {
		silenceRuntimeUsage(child)
	}
}

func newDaemonCmd(flags *globalFlags) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "daemon",
		Short: "Run or manage the agentd OS background service",
	}

	var localOnly, localAuth bool
	var listen string
	runCmd := &cobra.Command{
		Use:   "run",
		Short: "Run agentd in the foreground (Connect/gRPC local API + optional outbound control-plane tunnel)",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			return service.Run(ctx, flags.profile, flags.configPath, func(daemonCtx context.Context) error {
				return runDaemon(daemonCtx, flags, localOnly, listen, localAuth, cmd.OutOrStdout())
			})
		},
	}
	runCmd.Flags().BoolVar(&localOnly, "local", false, "disable outbound control-plane tunnel and serve local API only")
	runCmd.Flags().StringVar(&listen, "listen", "", "listen endpoint (host:port, unix://, npipe://, or auto for the profile socket)")
	runCmd.Flags().DurationVar(&flags.lockWait, "wait-for-lock", 0, "wait for a draining daemon to release the profile lock")
	runCmd.Flags().BoolVar(&flags.workspaceGrants, "workspace-grants", false, "enable workspace grants for personal --local --local-auth --listen auto")
	runCmd.Flags().BoolVar(&localAuth, "local-auth", false, "require the profile's local Bearer token")

	installCmd := &cobra.Command{
		Use:   "install",
		Short: "Install agentd as a user background service (launchd / systemd / Windows Service)",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			configPath, err := installConfigPath(flags.profile, flags.configPath)
			if err != nil {
				return err
			}
			svc, err := service.New(flags.profile, configPath, func(ctx context.Context) error {
				return runDaemon(ctx, flags, false, "", false, cmd.OutOrStdout())
			})
			if err != nil {
				return err
			}
			if err := svc.Install(); err != nil {
				return err
			}
			_, err = fmt.Fprintf(cmd.OutOrStdout(), "installed agentd OS service for profile %q\n", flags.profile)
			return err
		},
	}

	uninstallCmd := &cobra.Command{
		Use:   "uninstall",
		Short: "Uninstall the agentd OS background service for this profile",
		RunE: func(cmd *cobra.Command, _ []string) error {
			svc, err := service.New(flags.profile, "", func(ctx context.Context) error { return nil })
			if err != nil {
				return err
			}
			if err := svc.Uninstall(); err != nil {
				return err
			}
			_, err = fmt.Fprintf(cmd.OutOrStdout(), "uninstalled agentd OS service for profile %q\n", flags.profile)
			return err
		},
	}

	cmd.AddCommand(runCmd, installCmd, uninstallCmd, newDaemonStatusCmd(flags), newDaemonLogsCmd(flags))
	return cmd
}

func newRuntimeCmd(flags *globalFlags) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "runtime",
		Short: "Discover and probe installed built-in, YAML manifest, and plugin runtimes",
	}
	var levelStr string
	var level agentdv1.ProbeLevel
	listCmd := &cobra.Command{
		Use:   "list",
		Short: "List all registered runtimes and their probed capabilities",
		Args:  cobra.NoArgs,
		PreRunE: func(_ *cobra.Command, _ []string) error {
			switch levelStr {
			case "local":
				level = agentdv1.ProbeLevel_PROBE_LEVEL_LOCAL
			case "account":
				level = agentdv1.ProbeLevel_PROBE_LEVEL_ACCOUNT
			case "models":
				level = agentdv1.ProbeLevel_PROBE_LEVEL_MODELS
			default:
				return fmt.Errorf("invalid --level %q (want local, account, or models)", levelStr)
			}
			return nil
		},
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := config.Load(flags.profile, flags.configPath)
			if err != nil {
				return err
			}
			reg, plugins, err := app.BuildRuntimes(cmd.Context(), cfg)
			defer func() {
				for _, p := range plugins {
					p.Close()
				}
			}()
			if err != nil {
				return err
			}
			runtimes, err := reg.ProbeAll(cmd.Context(), level, nil)
			if err != nil {
				return err
			}
			if flags.jsonOut {
				enc := json.NewEncoder(cmd.OutOrStdout())
				enc.SetIndent("", "  ")
				return enc.Encode(runtimes)
			}
			ui := flags.outputUI(cmd)
			t := uiTable{ui: ui}
			columns := []string{ui.text("RUNTIME", "运行时"), ui.text("FAMILY", "协议族"), ui.text("SOURCE", "来源"),
				ui.text("INSTALLED", "已安装"), ui.text("VERSION", "版本"), ui.text("STEER", "即时输入"),
				ui.text("ATTRIBUTION", "归属级别"), ui.text("AUTH", "认证")}
			showModels := level == agentdv1.ProbeLevel_PROBE_LEVEL_MODELS
			if showModels {
				columns = append(columns, ui.text("MODEL CATALOG", "模型目录"), ui.text("MODEL (CONTEXT)", "模型（上下文）"))
			}
			t.header(columns...)
			for _, rt := range runtimes {
				cells := []string{textCell(rt.GetRuntimeId()), rt.GetProtocolFamily().String(), textCell(rt.GetSource()),
					ui.boolean(rt.GetInstalled()), ui.paint(dim, textCell(rt.GetVersion())),
					ui.boolean(rt.GetCapabilities().GetSupportsSteer()),
					rt.GetCapabilities().GetAttributionTier().String(), ui.status(runtimeAuthLabel(rt.GetAuthState()))}
				if showModels {
					cells = append(cells, runtimeCatalogLabel(rt), modelContextSummary(rt))
				}
				t.row(cells...)
			}
			return t.writeTo(cmd.OutOrStdout())
		},
	}
	listCmd.Flags().StringVar(&levelStr, "level", "local", "probe depth: local | account | models")
	cmd.AddCommand(listCmd, newInventoryCmd(flags))
	return cmd
}

func runtimeCatalogLabel(rt *agentdv1.RuntimeDescriptor) string {
	label := strings.ToLower(strings.TrimPrefix(rt.GetModelCatalogState().String(), "MODEL_CATALOG_STATE_"))
	if issue := rt.GetModelCatalogIssue(); issue != agentdv1.ModelCatalogIssue_MODEL_CATALOG_ISSUE_UNSPECIFIED {
		label += " (" + strings.ToLower(strings.TrimPrefix(issue.String(), "MODEL_CATALOG_ISSUE_")) + ")"
	}
	return label
}

func runtimeAuthLabel(state agentdv1.RuntimeAuthState) string {
	if state == agentdv1.RuntimeAuthState_RUNTIME_AUTH_STATE_UNSPECIFIED {
		return "not_probed"
	}
	return strings.ToLower(strings.TrimPrefix(state.String(), "RUNTIME_AUTH_STATE_"))
}

func newProfileCmd(flags *globalFlags) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "profile",
		Short: "Inspect resolved multi-profile configuration and isolation paths",
	}
	showCmd := &cobra.Command{
		Use:   "show",
		Short: "Print resolved profile configuration",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := config.Load(flags.profile, flags.configPath)
			if err != nil {
				return err
			}
			enc := json.NewEncoder(cmd.OutOrStdout())
			enc.SetIndent("", "  ")
			return enc.Encode(cfg)
		},
	}
	cmd.AddCommand(showCmd)
	return cmd
}

func newVersionCmd(flags *globalFlags) *cobra.Command {
	return &cobra.Command{
		Use:   "version",
		Short: "Print agentd version information",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if flags.jsonOut {
				return json.NewEncoder(cmd.OutOrStdout()).Encode(map[string]string{"version": version.Version, "commit": version.Commit})
			}
			_, err := fmt.Fprintf(cmd.OutOrStdout(), "agentd %s (commit %s)\n", version.Version, version.Commit)
			return err
		},
	}
}

func runDaemon(ctx context.Context, flags *globalFlags, localOnly bool, listen string, localAuth bool, out io.Writer) error {
	cfg, err := config.Load(flags.profile, flags.configPath)
	if err != nil {
		return err
	}
	if listen != "" {
		cfg.ListenAddr = listen
	}
	cfg.LocalAuth = cfg.LocalAuth || localAuth
	if flags.workspaceGrants {
		if err := cfg.ValidateWorkspaceGrants(localOnly); err != nil {
			return err
		}
	}
	logPath := cfg.EffectiveLogFilePath()
	logWriter, logErr := newRotatingLogWriter(logPath, daemonLogMaxBytes)
	if logErr == nil {
		defer logWriter.Close()
		out = composeDaemonLogOutput(out, logWriter)
	}
	logger := slog.New(slog.NewTextHandler(out, &slog.HandlerOptions{Level: slog.LevelInfo}))
	if logErr != nil {
		logger.Warn("could not open daemon log file", "path", logPath, "error", logErr)
	}
	application, err := app.ComposeWithLockWait(ctx, cfg, logger, flags.lockWait)
	if err != nil {
		return err
	}
	application.WorkspaceGrantsEnabled = flags.workspaceGrants
	return application.Run(ctx, localOnly)
}

func installConfigPath(profile, path string) (string, error) {
	if path == "" {
		return "", nil
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	info, err := os.Stat(abs)
	if err != nil {
		return "", err
	}
	if !info.Mode().IsRegular() {
		return "", fmt.Errorf("config path %q must be a regular file", abs)
	}
	if _, err := config.Load(profile, abs); err != nil {
		return "", err
	}
	return abs, nil
}
