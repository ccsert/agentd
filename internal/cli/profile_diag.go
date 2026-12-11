package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"agentd.dev/agentd/internal/app"
	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/localnet"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
	"github.com/spf13/cobra"
)

var tierOneRuntimes = []string{"codex", "claude", "pi", "opencode"}

type profileDiagnostic struct {
	Profile         string              `json:"profile"`
	Listen          string              `json:"listen_endpoint"`
	Daemon          string              `json:"daemon"`
	DaemonError     string              `json:"daemon_error,omitempty"`
	LocalAuth       bool                `json:"local_auth"`
	LocalAuthSource string              `json:"local_auth_source"`
	ControlPlane    string              `json:"control_plane"`
	ControlEndpoint string              `json:"control_plane_endpoint,omitempty"`
	BundleState     string              `json:"bundle_state"`
	BundleVersion   string              `json:"bundle_version,omitempty"`
	Locks           []bundleLock        `json:"locked_items"`
	ScratchDir      string              `json:"scratch_dir"`
	ScratchState    string              `json:"scratch_state"`
	ScratchWritable bool                `json:"scratch_writable"`
	ScratchError    string              `json:"scratch_error,omitempty"`
	Runtimes        []runtimeDiagnostic `json:"tier_one_runtimes"`
	RuntimeError    string              `json:"runtime_error,omitempty"`
}

type bundleLock struct {
	Kind   string `json:"kind"`
	ID     string `json:"id"`
	Source string `json:"source"`
}

type runtimeDiagnostic struct {
	ID              string   `json:"id"`
	Installed       bool     `json:"installed"`
	Version         string   `json:"version,omitempty"`
	Auth            string   `json:"auth"`
	ApprovalModes   []string `json:"approval_modes,omitempty"`
	Resume          bool     `json:"supports_resume"`
	Steer           bool     `json:"supports_steer"`
	ToolAllowlist   bool     `json:"supports_mcp_allowed_tools"`
	ExcludeUserConf bool     `json:"supports_user_config_exclude"`
}

func diagnoseProfile(cmd *cobra.Command, flags *globalFlags) error {
	cfg, err := config.Load(flags.profile, flags.configPath)
	if err != nil {
		return err
	}
	result := collectProfileDiagnostic(cmd.Context(), flags, cfg)
	if flags.jsonOut {
		return json.NewEncoder(cmd.OutOrStdout()).Encode(result)
	}

	ui := flags.outputUI(cmd)
	table := uiTable{ui: ui}
	table.field(ui.text("Profile", "配置档"), textCell(result.Profile))
	table.field(ui.text("Listen", "侦听地址"), textCell(result.Listen))
	table.field(ui.text("Daemon", "守护进程"), textCell(strings.TrimSpace(result.Daemon+" "+result.DaemonError)))
	table.field(ui.text("Local authentication", "本机认证"), fmt.Sprintf("%t (%s)", result.LocalAuth, result.LocalAuthSource))
	table.field(ui.text("Control plane", "控制面"), textCell(strings.TrimSpace(result.ControlPlane+" "+result.ControlEndpoint)))
	table.field(ui.text("CapabilityBundle", "能力包"), textCell(strings.TrimSpace(result.BundleState+" "+result.BundleVersion)))
	for _, lock := range result.Locks {
		table.field(ui.text("Locked", "锁定项"), textCell(fmt.Sprintf("%s %s (%s)", lock.Kind, lock.ID, lock.Source)))
	}
	table.field(ui.text("Scratch", "临时目录"), textCell(strings.TrimSpace(fmt.Sprintf("%s  %s  %s", result.ScratchDir, result.ScratchState, result.ScratchError))))
	for _, runtime := range result.Runtimes {
		table.field("Tier-1 "+runtime.ID, textCell(fmt.Sprintf(ui.text("installed=%t  version=%s  auth=%s  approval=%s  resume=%t  steer=%t  allowed_tools=%t  exclude_user_config=%t",
			"已安装=%t  版本=%s  认证=%s  审批=%s  恢复=%t  即时输入=%t  allowed_tools=%t  exclude_user_config=%t"),
			runtime.Installed, runtime.Version, runtime.Auth, strings.Join(runtime.ApprovalModes, ","),
			runtime.Resume, runtime.Steer, runtime.ToolAllowlist, runtime.ExcludeUserConf)))
	}
	if result.RuntimeError != "" {
		table.field(ui.text("Runtime probe", "运行时探测"), textCell(result.RuntimeError))
	}
	return table.writeTo(cmd.OutOrStdout())
}

func collectProfileDiagnostic(ctx context.Context, flags *globalFlags, cfg config.Config) profileDiagnostic {
	r := core.NewRedactor()
	d := profileDiagnostic{
		Profile: diagnosticText(r, cfg.Profile), Listen: diagnosticText(r, cfg.ListenAddr),
		Daemon: "unavailable", LocalAuth: cfg.LocalAuth, LocalAuthSource: "profile",
		ControlEndpoint: diagnosticText(r, cfg.ControlPlaneEndpoint), ControlPlane: "unknown",
		BundleState: "unavailable", ScratchDir: diagnosticText(r, cfg.EffectiveScratchDir()),
	}
	if d.Listen == "auto" {
		d.Listen = diagnosticText(r, cfg.DefaultLocalSocketAddr())
	}
	if d.ControlEndpoint == "" {
		d.ControlPlane = "unconfigured"
	}
	scratchState, scratchErr := checkScratch(cfg.EffectiveScratchDir())
	d.ScratchState = scratchState
	d.ScratchWritable = scratchErr == nil
	if scratchErr != nil {
		d.ScratchError = diagnosticText(r, scratchErr.Error())
	}
	client, addr, err := flags.daemonClientWithConfig(&cfg, localnet.NewHTTPClient)
	if addr != "" {
		d.Listen = diagnosticText(r, addr)
	}
	var descriptors []*pb.RuntimeDescriptor
	if err == nil {
		var status *connect.Response[pb.GetStatusResponse]
		statusCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
		status, err = client.GetStatus(statusCtx, connect.NewRequest(&pb.GetStatusRequest{SkipRuntimeProbe: true}))
		cancel()
		if err == nil {
			d.Daemon = "reachable"
			descriptors = status.Msg.GetMachine().GetRuntimes()
			d.readStatus(r, status.Msg)
			capsCtx, stop := context.WithTimeout(ctx, 2*time.Second)
			caps, capErr := client.GetEffectiveCapabilities(capsCtx, connect.NewRequest(&pb.GetEffectiveCapabilitiesRequest{}))
			stop()
			if capErr == nil {
				d.readBundle(r, caps.Msg.GetActiveBundle())
			}
			if len(descriptors) == 0 {
				probeCtx, stopProbe := context.WithTimeout(ctx, 8*time.Second)
				probe, probeErr := client.ProbeRuntimes(probeCtx, connect.NewRequest(&pb.ProbeRuntimesRequest{
					Level: pb.ProbeLevel_PROBE_LEVEL_LOCAL, RuntimeIds: tierOneRuntimes,
				}))
				stopProbe()
				if probeErr != nil {
					d.RuntimeError = diagnosticText(r, probeErr.Error())
				} else {
					descriptors = probe.Msg.GetRuntimes()
				}
			}
		}
	}
	if err != nil {
		d.DaemonError = diagnosticText(r, err.Error())
		if connect.CodeOf(err) == connect.CodeUnauthenticated {
			d.Daemon = "authentication_required"
		}
		probeCtx, stop := context.WithTimeout(ctx, 7*time.Second)
		defer stop()
		descriptors, err = app.ProbeBuiltinRuntimes(probeCtx, cfg, tierOneRuntimes)
		if err != nil {
			d.RuntimeError = diagnosticText(r, err.Error())
		}
	}
	for _, id := range tierOneRuntimes {
		i := slices.IndexFunc(descriptors, func(desc *pb.RuntimeDescriptor) bool { return desc.GetRuntimeId() == id })
		if i < 0 {
			continue
		}
		desc := descriptors[i]
		cap := desc.GetCapabilities()
		d.Runtimes = append(d.Runtimes, runtimeDiagnostic{
			ID: id, Installed: desc.GetInstalled(), Version: diagnosticText(r, desc.GetVersion()), Auth: runtimeAuthLabel(desc.GetAuthState()),
			ApprovalModes: diagnosticApprovalModes(r, cap), Resume: cap.GetSupportsResume(), Steer: cap.GetSupportsSteer(),
			ToolAllowlist: cap.GetSupportsMcpAllowedTools(), ExcludeUserConf: cap.GetSupportsUserConfigExclude(),
		})
	}
	return d
}

func (d *profileDiagnostic) readStatus(r *core.Redactor, msg *pb.GetStatusResponse) {
	if profile := msg.GetMachine().GetProfileName(); profile != "" {
		d.Profile = diagnosticText(r, profile)
	}
	if msg.GetListenEndpoint() != "" {
		d.Listen = diagnosticText(r, msg.GetListenEndpoint())
	}
	if msg.LocalAuthEnabled != nil {
		d.LocalAuth, d.LocalAuthSource = msg.GetLocalAuthEnabled(), "daemon"
	}
	d.ControlEndpoint = diagnosticText(r, msg.GetControlPlaneEndpoint())
	switch {
	case msg.GetConnectedToControlPlane():
		d.ControlPlane = "connected"
	case d.ControlEndpoint != "":
		d.ControlPlane = "disconnected"
	default:
		d.ControlPlane = "unconfigured"
	}
}

func (d *profileDiagnostic) readBundle(r *core.Redactor, bundle *pb.CapabilityBundle) {
	d.BundleState = "none"
	if bundle == nil {
		return
	}
	d.BundleState, d.BundleVersion = "active", diagnosticText(r, bundle.GetBundleVersion())
	add := func(kind, id string, locked bool) {
		if locked {
			d.Locks = append(d.Locks, bundleLock{Kind: kind, ID: diagnosticText(r, id), Source: "CapabilityBundle " + d.BundleVersion})
		}
	}
	for _, mcp := range bundle.GetMcpServers() {
		add("mcp", mcp.GetName(), mcp.GetLocked())
	}
	for _, provider := range bundle.GetModelProviders() {
		add("model_provider", provider.GetProviderId(), provider.GetLocked())
	}
	for _, layer := range bundle.GetInstructionLayers() {
		add("instruction_layer", layer.GetId(), layer.GetLocked())
	}
	for _, skill := range bundle.GetSkills() {
		add("skill", skill.GetName(), skill.GetLocked())
	}
}

func checkScratch(path string) (string, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return "unavailable", err
	}
	state := "writable"
	for dir := abs; ; dir = filepath.Dir(dir) {
		f, err := os.CreateTemp(dir, ".agentd-diag-")
		if err == nil {
			if err := errors.Join(f.Close(), os.Remove(f.Name())); err != nil {
				return "unavailable", err
			}
			return state, nil
		}
		if !errors.Is(err, os.ErrNotExist) || filepath.Dir(dir) == dir {
			return "unavailable", err
		}
		state = "parent_writable"
	}
}
