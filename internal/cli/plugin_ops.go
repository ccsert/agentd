package cli

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"text/tabwriter"
	"time"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/pluginmgr"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
	"github.com/spf13/cobra"
)

func newPluginInstallCmd(flags *globalFlags) *cobra.Command {
	var req pluginmgr.InstallRequest
	cmd := &cobra.Command{
		Use: "install <source-path>", Short: "Install a local plugin binary or archive",
		Args: cobra.ExactArgs(1), SilenceUsage: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := config.Load(flags.profile, flags.configPath)
			if err != nil {
				return err
			}
			req.Path = args[0]
			result, err := pluginmgr.Install(cfg, req)
			if err != nil {
				return err
			}
			return writePluginInstallResult(cmd, result, flags.jsonOut)
		},
	}
	cmd.Flags().StringVar(&req.ManifestPath, "manifest", "", "path to the package manifest")
	cmd.Flags().StringVar(&req.SHA256, "sha256", "", "expected SHA-256 of the plugin binary")
	cmd.Flags().BoolVar(&req.Enable, "enable", false, "enable the plugin for the current profile")
	return cmd
}

func newPluginRollbackCmd(flags *globalFlags) *cobra.Command {
	return &cobra.Command{
		Use: "rollback <name>", Short: "Restore the preceding plugin version", Args: cobra.ExactArgs(1), SilenceUsage: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := config.Load(flags.profile, flags.configPath)
			if err != nil {
				return err
			}
			result, err := pluginmgr.Rollback(cfg, args[0])
			if err != nil {
				return err
			}
			return writePluginInstallResult(cmd, result, flags.jsonOut)
		},
	}
}

func writePluginInstallResult(cmd *cobra.Command, result pluginmgr.InstallResult, jsonOut bool) error {
	const reminder = "Review the SHA-256 and update plugin_sha256_allowlist manually."
	kind := pluginKindLabel(result.Kind)
	if jsonOut {
		return json.NewEncoder(cmd.OutOrStdout()).Encode(struct {
			Name              string `json:"name"`
			Kind              string `json:"kind"`
			Version           string `json:"version"`
			PreviousVersion   string `json:"previous_version,omitempty"`
			Enabled           bool   `json:"enabled"`
			SHA256            string `json:"sha256"`
			AllowlistSnippet  string `json:"allowlist_snippet"`
			AllowlistReminder string `json:"allowlist_reminder"`
		}{
			Name: result.Name, Kind: kind, Version: result.Version, PreviousVersion: result.PreviousVersion,
			Enabled: result.Enabled, SHA256: result.SHA256, AllowlistSnippet: result.AllowlistSnippet, AllowlistReminder: reminder,
		})
	}
	w := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 4, 2, ' ', 0)
	fmt.Fprintln(w, "NAME\tKIND\tVERSION\tPREVIOUS VERSION\tENABLED\tSHA256")
	fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%t\t%s\n", result.Name, kind, result.Version, result.PreviousVersion, result.Enabled, result.SHA256)
	if err := w.Flush(); err != nil {
		return err
	}
	_, err := fmt.Fprintf(cmd.OutOrStdout(), "\n%s\n%s\n", reminder, result.AllowlistSnippet)
	return err
}

func newPluginEnabledCmd(flags *globalFlags, enabled bool) *cobra.Command {
	action, summary := "disable", "Disable a plugin for the current profile"
	if enabled {
		action, summary = "enable", "Enable a plugin for the current profile"
	}
	return &cobra.Command{
		Use: action + " <name>", Short: summary, Args: cobra.ExactArgs(1), SilenceUsage: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := config.Load(flags.profile, flags.configPath)
			if err != nil {
				return err
			}
			return pluginmgr.SetEnabled(cfg, args[0], enabled)
		},
	}
}

func newPluginRemoveCmd(flags *globalFlags) *cobra.Command {
	var purge bool
	cmd := &cobra.Command{
		Use: "remove <name>", Short: "Remove the active plugin installation",
		Args: cobra.ExactArgs(1), SilenceUsage: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := config.Load(flags.profile, flags.configPath)
			if err != nil {
				return err
			}
			return pluginmgr.Remove(cfg, args[0], purge)
		},
	}
	cmd.Flags().BoolVar(&purge, "purge", false, "also remove archived plugin versions")
	return cmd
}

func newPluginReloadCmd(flags *globalFlags) *cobra.Command {
	var timeout time.Duration
	cmd := &cobra.Command{
		Use: "reload [name...]", Short: "Reload daemon plugins and drain preceding generations",
		Args: cobra.ArbitraryArgs, SilenceUsage: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			seconds := timeout / time.Second
			if timeout < 0 || timeout%time.Second != 0 || seconds > math.MaxInt32 {
				return errors.New("--drain-timeout must be a non-negative whole number of seconds within int32 range")
			}
			client, err := flags.daemonClient()
			if err != nil {
				return fmt.Errorf("reload daemon plugins: %w", err)
			}
			resp, err := client.ReloadPlugins(cmd.Context(), connect.NewRequest(&pb.ReloadPluginsRequest{
				PluginNames: args, DrainTimeoutSeconds: int32(seconds),
			}))
			if err != nil {
				return fmt.Errorf("reload daemon plugins: %w", err)
			}
			result := resp.Msg
			// Project the reload receipt without including RPC option values.
			if flags.jsonOut {
				err = json.NewEncoder(cmd.OutOrStdout()).Encode(struct {
					Reloaded []string `json:"reloaded"`
					Draining []string `json:"draining"`
					Errors   []string `json:"errors"`
				}{result.GetReloaded(), result.GetDraining(), result.GetErrors()})
			} else {
				w := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 4, 2, ' ', 0)
				fmt.Fprintln(w, "RESULT\tPLUGIN OR ERROR")
				for _, name := range result.GetReloaded() {
					fmt.Fprintf(w, "RELOADED\t%q\n", name)
				}
				for _, name := range result.GetDraining() {
					fmt.Fprintf(w, "DRAINING\t%q\n", name)
				}
				for _, failure := range result.GetErrors() {
					fmt.Fprintf(w, "ERROR\t%q\n", failure)
				}
				err = w.Flush()
			}
			if failures := len(result.GetErrors()); failures > 0 {
				return errors.Join(err, fmt.Errorf("plugin reload reported %d error(s)", failures))
			}
			return err
		},
	}
	cmd.Flags().DurationVar(&timeout, "drain-timeout", 30*time.Second, "maximum time to drain old generations (whole seconds)")
	return cmd
}
