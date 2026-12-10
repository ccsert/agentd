package cli

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/pluginmgr"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
	"github.com/spf13/cobra"
)

func newPluginCmd(flags *globalFlags) *cobra.Command {
	cmd := &cobra.Command{Use: "plugin", Short: "Manage local plugins"}
	cmd.AddCommand(
		newPluginListCmd(flags, false),
		newPluginListCmd(flags, true),
		newPluginInspectCmd(flags),
		newPluginInstallCmd(flags),
		newPluginRollbackCmd(flags),
		newPluginEnabledCmd(flags, true),
		newPluginEnabledCmd(flags, false),
		newPluginRemoveCmd(flags),
		newPluginOptionsCmd(flags),
		newPluginReloadCmd(flags),
	)
	return cmd
}

func newPluginListCmd(flags *globalFlags, verify bool) *cobra.Command {
	var live bool
	cmd := &cobra.Command{
		Use: "list", Short: "List local plugins and manifests", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := config.Load(flags.profile, flags.configPath)
			if err != nil {
				return err
			}
			views, readErr, verifyErr := pluginmgr.InspectAll(cfg)
			var statuses []*pb.PluginRuntimeStatus
			if live {
				statuses, err = listLivePlugins(cmd, flags)
				if err != nil {
					return errors.Join(readErr, err)
				}
			}
			rows := pluginListRows(views, statuses, verify)
			err = writePluginList(cmd, rows, flags, live, verify)
			if verify {
				return errors.Join(err, readErr, verifyErr)
			}
			return errors.Join(err, readErr)
		},
	}
	if verify {
		cmd.Use = "verify"
		cmd.Short = "Verify local plugin files, metadata and options"
	} else {
		cmd.Flags().BoolVar(&live, "live", false, "include daemon plugin generations")
	}
	return cmd
}

func newPluginInspectCmd(flags *globalFlags) *cobra.Command {
	var live bool
	cmd := &cobra.Command{
		Use: "inspect <name>", Short: "Inspect a local plugin", Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := config.Load(flags.profile, flags.configPath)
			if err != nil {
				return err
			}
			view, readErr, _ := pluginmgr.InspectOne(cfg, args[0])
			if readErr != nil && (!live || !errors.Is(readErr, pluginmgr.ErrPluginNotFound)) {
				return readErr
			}
			var statuses []*pb.PluginRuntimeStatus
			if live {
				statuses, err = listLivePlugins(cmd, flags)
				if err != nil {
					return err
				}
			}
			if view.Status == nil {
				for _, status := range statuses {
					if status.GetName() == args[0] {
						view.Status = daemonOnlyPlugin(status)
						break
					}
				}
				if view.Status == nil {
					return readErr
				}
			}
			return writePluginInspection(cmd, view, liveGenerations(view.Status, statuses), flags.jsonOut)
		},
	}
	cmd.Flags().BoolVar(&live, "live", false, "include daemon plugin generations")
	return cmd
}

func listLivePlugins(cmd *cobra.Command, flags *globalFlags) ([]*pb.PluginRuntimeStatus, error) {
	client, err := flags.daemonClient()
	if err != nil {
		return nil, fmt.Errorf("list daemon plugins: %w", err)
	}
	resp, err := client.ListPlugins(cmd.Context(), connect.NewRequest(&pb.ListPluginsRequest{}))
	if err != nil {
		return nil, fmt.Errorf("list daemon plugins: %w", err)
	}
	return resp.Msg.GetPlugins(), nil
}

type pluginListRow struct {
	Name         string             `json:"name"`
	Kind         string             `json:"kind"`
	Version      string             `json:"version"`
	Enabled      string             `json:"enabled"`
	Allowlist    string             `json:"allowlist"`
	State        string             `json:"state"`
	SHA256       string             `json:"sha256,omitempty"`
	Source       string             `json:"source,omitempty"`
	Live         []pluginGeneration `json:"live,omitempty"`
	VerifyErrors []string           `json:"verify_errors,omitempty"`
}

type pluginGeneration struct {
	State         string   `json:"state"`
	Generation    int64    `json:"generation"`
	ActiveUses    int32    `json:"active_uses"`
	PluginVersion string   `json:"plugin_version"`
	APIVersion    string   `json:"api_version"`
	SHA256        string   `json:"sha256,omitempty"`
	Capabilities  []string `json:"capabilities,omitempty"`
	LastError     string   `json:"last_error,omitempty"`
}

func pluginKindLabel(kind pb.PluginKind) string {
	return pluginEnumLabel(kind.String(), "PLUGIN_KIND_")
}

func pluginEnumLabel(value, prefix string) string {
	label := strings.ToLower(strings.TrimPrefix(value, prefix))
	return strings.ReplaceAll(label, "_", "-")
}

func pluginStateLabel(state pb.PluginLifecycleState) string {
	return pluginEnumLabel(state.String(), "PLUGIN_LIFECYCLE_STATE_")
}

func liveGenerations(plugin *pb.PluginRuntimeStatus, statuses []*pb.PluginRuntimeStatus) []pluginGeneration {
	var generations []pluginGeneration
	for _, status := range statuses {
		if status.GetName() != plugin.GetName() || (status.GetKind() != pb.PluginKind_PLUGIN_KIND_UNSPECIFIED &&
			plugin.GetKind() != pb.PluginKind_PLUGIN_KIND_UNSPECIFIED && status.GetKind() != plugin.GetKind()) {
			continue
		}
		generations = append(generations, pluginGeneration{
			State: pluginStateLabel(status.GetState()), Generation: status.GetGeneration(), ActiveUses: status.GetActiveUses(),
			PluginVersion: status.GetPluginVersion(), APIVersion: status.GetApiVersion(),
			SHA256: status.GetSha256(), Capabilities: status.GetCapabilities(), LastError: status.GetLastError(),
		})
	}
	return generations
}

func pluginListRows(views []pluginmgr.Inspection, statuses []*pb.PluginRuntimeStatus, verify bool) []pluginListRow {
	rows := make([]pluginListRow, 0, len(views))
	type identity struct {
		name string
		kind pb.PluginKind
	}
	seen := make(map[identity]bool)
	seenNames := make(map[string]bool)
	add := func(status *pb.PluginRuntimeStatus, verifyErrors []string) {
		seen[identity{status.GetName(), status.GetKind()}] = true
		seenNames[status.GetName()] = true
		rows = append(rows, pluginListRow{
			Name: status.GetName(), Kind: pluginKindLabel(status.GetKind()),
			Version: status.GetInstalledVersion(), Enabled: strconv.FormatBool(status.GetEnabled()),
			Allowlist: status.GetAllowlistStatus(), State: pluginStateLabel(status.GetState()),
			SHA256: status.GetSha256(), Source: status.GetSource(),
			Live: liveGenerations(status, statuses), VerifyErrors: verifyErrors,
		})
	}
	for _, view := range views {
		// An allowlist-only entry for a missing file belongs in verification.
		if !verify && view.Installed == nil && view.LastLoaded == nil &&
			slices.Contains(view.VerifyErrors, "plugin binary is missing") {
			continue
		}
		var failures []string
		if verify {
			failures = view.VerifyErrors
		}
		add(view.Status, failures)
	}
	for _, status := range statuses {
		name, kind := status.GetName(), status.GetKind()
		if name == "" || seen[identity{name, kind}] || (kind == pb.PluginKind_PLUGIN_KIND_UNSPECIFIED && seenNames[name]) {
			continue
		}
		add(daemonOnlyPlugin(status), nil)
	}
	return rows
}

// The daemon can still have generations for a plugin removed from disk.
func daemonOnlyPlugin(status *pb.PluginRuntimeStatus) *pb.PluginRuntimeStatus {
	return &pb.PluginRuntimeStatus{
		Name: status.GetName(), Kind: status.GetKind(), Enabled: status.GetEnabled(),
		AllowlistStatus: status.GetAllowlistStatus(), Source: status.GetSource(),
	}
}

func writePluginList(cmd *cobra.Command, rows []pluginListRow, flags *globalFlags, live, verify bool) error {
	if flags.jsonOut {
		return json.NewEncoder(cmd.OutOrStdout()).Encode(rows)
	}
	ui := flags.outputUI(cmd)
	t := uiTable{ui: ui}
	headers := []string{ui.text("NAME", "名称"), ui.text("KIND", "类型"), ui.text("VERSION", "版本"),
		ui.text("ENABLED", "已启用"), ui.text("ALLOWLIST", "允许列表"), ui.text("STATE", "状态"), "SHA256"}
	if live {
		headers = append(headers, ui.text("GENERATION", "代次"), ui.text("ACTIVE USES", "使用中"),
			ui.text("PLUGIN VERSION", "插件版本"), ui.text("API VERSION", "API 版本"), ui.text("LAST ERROR", "最近错误"))
	}
	if verify {
		headers = append(headers, ui.text("VERIFICATION ERRORS", "校验错误"))
	}
	t.header(headers...)
	for _, row := range rows {
		for _, g := range row.Live {
			t.row(append(pluginListColumns(ui, row, g.State), fmt.Sprintf("%d", g.Generation), fmt.Sprintf("%d", g.ActiveUses),
				quotePluginField(g.PluginVersion), quotePluginField(g.APIVersion), quotePluginField(g.LastError))...)
		}
		if len(row.Live) != 0 {
			continue
		}
		cells := pluginListColumns(ui, row, row.State)
		if verify {
			cells = append(cells, quotePluginField(strings.Join(row.VerifyErrors, "; ")))
		}
		t.row(cells...)
	}
	return t.writeTo(cmd.OutOrStdout())
}

func pluginListColumns(ui terminalUI, row pluginListRow, state string) []string {
	return []string{textCell(row.Name), textCell(row.Kind), textCell(row.Version), ui.status(row.Enabled),
		ui.status(row.Allowlist), ui.status(state), ui.paint(dim, textCell(row.SHA256))}
}

func quotePluginField(value string) string {
	if value == "" {
		return ""
	}
	return fmt.Sprintf("%q", value)
}
