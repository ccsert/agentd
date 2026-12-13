package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"strings"
	"sync"
	"time"

	"agentd.dev/agentd/internal/app"
	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/localnet"
	"agentd.dev/agentd/internal/procgroup"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
	"github.com/spf13/cobra"
)

const (
	doctorOK   = "OK"
	doctorWarn = "WARN"
	doctorFail = "FAIL"
)

type doctorReport struct {
	Status                  string                   `json:"status"`
	Profile                 string                   `json:"profile"`
	DataDir                 string                   `json:"data_dir,omitempty"`
	LocalSyncMode           string                   `json:"local_sync_mode,omitempty"`
	RemoteDispatchMode      string                   `json:"remote_dispatch_mode,omitempty"`
	MaxConcurrentRuns       int                      `json:"max_concurrent_runs,omitempty"`
	MaxRemoteConcurrentRuns int                      `json:"max_remote_concurrent_runs,omitempty"`
	ProbeLevel              string                   `json:"probe_level"`
	DaemonReachable         bool                     `json:"daemon_reachable"`
	ConnectedToControlPlane *bool                    `json:"connected_to_control_plane,omitempty"`
	Checks                  []doctorCheck            `json:"checks"`
	ConfigProvenance        []config.ProvenanceEntry `json:"config_provenance,omitempty"`
}

type doctorCheck struct {
	Name    string         `json:"name"`
	Status  string         `json:"status"`
	Detail  string         `json:"detail"`
	Runtime *doctorRuntime `json:"runtime,omitempty"`
}

type doctorRuntime struct {
	ID            string `json:"id"`
	Source        string `json:"source"`
	Family        string `json:"protocol_family"`
	Version       string `json:"version,omitempty"`
	Installed     bool   `json:"installed"`
	AuthState     string `json:"auth_state"`
	Authenticated *bool  `json:"authenticated,omitempty"`
}

func newDoctorCmd(flags *globalFlags) *cobra.Command {
	var deep, explainConfig bool
	cmd := &cobra.Command{
		Use: "doctor", Short: "Check profile configuration, tools, runtimes, and daemon connectivity",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			ctx, cancel := interruptContext(cmd)
			defer cancel()
			report, configErr := diagnose(ctx, flags, deep, explainConfig)
			if report.Status == doctorFail && configErr == nil {
				configErr = errors.New("doctor checks failed")
			}
			out := cmd.OutOrStdout()
			if flags.jsonOut {
				enc := json.NewEncoder(out)
				enc.SetIndent("", "  ")
				return errors.Join(configErr, enc.Encode(report))
			}
			return errors.Join(configErr, report.writeTable(out, flags.outputUI(cmd)))
		},
	}
	cmd.Flags().BoolVar(&deep, "deep", false, "probe runtime account and handshake health")
	cmd.Flags().BoolVar(&explainConfig, "explain-config", false, "show effective profile settings and configuration sources")
	return cmd
}

func diagnose(ctx context.Context, flags *globalFlags, deep, explainConfig bool) (doctorReport, error) {
	level := agentdv1.ProbeLevel_PROBE_LEVEL_LOCAL
	if deep {
		level = agentdv1.ProbeLevel_PROBE_LEVEL_ACCOUNT
	}
	report := doctorReport{Status: doctorOK, Profile: flags.profile, ProbeLevel: level.String()}
	var cfg config.Config
	var err error
	if explainConfig {
		var resolved *config.Config
		resolved, report.ConfigProvenance, err = config.LoadWithProvenance(flags.profile, flags.configPath)
		if err == nil {
			cfg = *resolved
		}
	} else {
		cfg, err = config.Load(flags.profile, flags.configPath)
	}
	if err != nil {
		report.add(doctorCheck{Name: "profile config", Status: doctorFail, Detail: err.Error()})
		return report, err
	}
	report.Profile, report.DataDir = cfg.Profile, cfg.DataDir
	report.LocalSyncMode, report.RemoteDispatchMode = cfg.EffectiveLocalSyncMode(), cfg.EffectiveRemoteDispatchMode()
	report.MaxConcurrentRuns, report.MaxRemoteConcurrentRuns = cfg.MaxConcurrentRuns, cfg.EffectiveMaxRemoteConcurrentRuns()
	report.add(doctorCheck{Name: "profile config", Status: doctorOK, Detail: "loaded and validated"})
	report.checkTools(ctx)
	report.checkRuntimes(ctx, cfg, level)
	report.checkWorkspaceInventory(ctx, cfg)
	report.checkLifecycleHooks(ctx, cfg)
	report.checkDaemon(ctx, flags, &cfg)
	return report, nil
}

func (r *doctorReport) add(check doctorCheck) {
	r.Checks = append(r.Checks, check)
	if check.Status == doctorFail || (r.Status == doctorOK && check.Status == doctorWarn) {
		r.Status = check.Status
	}
}

func (r *doctorReport) checkTools(ctx context.Context) {
	git, err := exec.LookPath("git")
	r.add(doctorVersion(ctx, "git", git, err, "--version"))

	docker, err := exec.LookPath("docker")
	r.add(doctorVersion(ctx, "docker CLI", docker, err, "--version"))
	r.add(doctorVersion(ctx, "docker daemon", docker, err, "version", "--format", "{{.Server.Version}}"))
}

func doctorVersion(ctx context.Context, name, path string, lookupErr error, args ...string) doctorCheck {
	if lookupErr != nil {
		return doctorCheck{Name: name, Status: doctorWarn, Detail: lookupErr.Error()}
	}
	version, err := toolVersion(ctx, path, args...)
	if err != nil {
		return doctorCheck{Name: name, Status: doctorWarn, Detail: fmt.Sprintf("version check failed: %v", err)}
	}
	return doctorCheck{Name: name, Status: doctorOK, Detail: version}
}

func toolVersion(ctx context.Context, path string, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer cancel()
	cmd := exec.CommandContext(ctx, path, args...)
	var stdout bytes.Buffer
	cmd.Stdout = &stdout
	cmd.WaitDelay = time.Second
	procgroup.Configure(cmd)

	// Cancellation can race with process-group assignment on Windows.
	assigned := make(chan struct{})
	cleanup := sync.OnceFunc(func() { procgroup.Terminate(cmd, 0) })
	cmd.Cancel = func() error {
		<-assigned
		cleanup()
		return nil
	}
	if err := cmd.Start(); err != nil {
		return "", err
	}
	assignErr := procgroup.Assign(cmd)
	close(assigned)
	defer cleanup()
	if assignErr != nil {
		cleanup()
	}
	waitErr := cmd.Wait()
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if err := errors.Join(assignErr, waitErr); err != nil {
		return "", err
	}
	firstLine, _, _ := strings.Cut(strings.TrimSpace(stdout.String()), "\n")
	if version := strings.TrimSpace(firstLine); version != "" {
		return version, nil
	}
	return "", errors.New("no version reported")
}

func (r *doctorReport) checkRuntimes(ctx context.Context, cfg config.Config, level agentdv1.ProbeLevel) {
	reg, plugins, err := app.BuildRuntimes(ctx, cfg)
	defer func() {
		for _, p := range plugins {
			p.Close()
		}
	}()
	if err != nil {
		r.add(doctorCheck{Name: "runtime inventory", Status: doctorWarn, Detail: err.Error()})
		return
	}
	runtimes, err := reg.ProbeAll(ctx, level, nil)
	if err != nil {
		r.add(doctorCheck{Name: "runtime inventory", Status: doctorWarn, Detail: err.Error()})
		return
	}
	r.add(doctorCheck{Name: "runtime inventory", Status: doctorOK, Detail: fmt.Sprintf("%d registered", len(runtimes))})
	for _, runtime := range runtimes {
		rt := &doctorRuntime{
			AuthState: runtimeAuthLabel(runtime.GetAuthState()),
			ID:        runtime.GetRuntimeId(), Source: runtime.GetSource(), Version: runtime.GetVersion(),
			Family: enumLabel(runtime.GetProtocolFamily(), "PROTOCOL_FAMILY_"), Installed: runtime.GetInstalled(),
		}
		check := doctorCheck{
			Name: "runtime/" + rt.ID, Status: doctorOK, Runtime: rt,
			Detail: fmt.Sprintf("%s (%s)", rt.Family, rt.Source),
		}
		if rt.Version != "" {
			check.Detail += " " + rt.Version
		}
		check.describeReadiness(level, runtime.GetAuthState())
		r.add(check)
	}
}

func (c *doctorCheck) describeReadiness(level agentdv1.ProbeLevel, auth agentdv1.RuntimeAuthState) {
	if auth == agentdv1.RuntimeAuthState_RUNTIME_AUTH_STATE_PROBE_FAILED {
		c.Status = doctorWarn
		c.Detail += "; probe failed"
	} else if !c.Runtime.Installed {
		c.Status = doctorWarn
		c.Detail += "; unavailable"
	} else if level == agentdv1.ProbeLevel_PROBE_LEVEL_ACCOUNT {
		switch auth {
		case agentdv1.RuntimeAuthState_RUNTIME_AUTH_STATE_AUTHENTICATED:
			c.Runtime.Authenticated = new(true)
			c.Detail += "; authenticated"
		case agentdv1.RuntimeAuthState_RUNTIME_AUTH_STATE_UNAUTHENTICATED:
			c.Runtime.Authenticated = new(false)
			c.Status = doctorWarn
			c.Detail += "; signed out"
		default:
			c.Status = doctorWarn
			c.Detail += "; authentication unconfirmed"
		}
	}
}

func (r *doctorReport) checkWorkspaceInventory(ctx context.Context, cfg config.Config) {
	reg, plugins, err := app.BuildWorkspacePlugins(ctx, cfg)
	defer func() {
		for _, plugin := range plugins {
			plugin.Close()
		}
	}()
	check := doctorCheck{Name: "workspace inventory", Status: doctorOK}
	if err != nil {
		check.Status, check.Detail = doctorWarn, err.Error()
	} else {
		check.Detail = strings.Join(reg.Names(), ", ")
	}
	r.add(check)
}

func (r *doctorReport) checkLifecycleHooks(ctx context.Context, cfg config.Config) {
	hooks, plugins, err := app.BuildLifecycleHooks(ctx, cfg)
	defer func() {
		for _, plugin := range plugins {
			plugin.Close()
		}
	}()
	check := doctorCheck{Name: "lifecycle hooks", Status: doctorOK, Detail: "0 configured"}
	if err != nil {
		check.Status, check.Detail = doctorWarn, err.Error()
	} else if len(hooks) > 0 {
		names := make([]string, 0, len(hooks))
		for _, hook := range hooks {
			names = append(names, hook.Name())
		}
		check.Detail = fmt.Sprintf("%d configured (%s)", len(names), strings.Join(names, ", "))
	}
	r.add(check)
}

func (r *doctorReport) checkDaemon(ctx context.Context, flags *globalFlags, cfg *config.Config) {
	client, _, err := flags.daemonClientWithConfig(cfg, localnet.NewHTTPClient)
	if err == nil {
		probeCtx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
		defer cancel()
		var resp *connect.Response[agentdv1.GetStatusResponse]
		resp, err = client.GetStatus(probeCtx, connect.NewRequest(&agentdv1.GetStatusRequest{}))
		if err == nil {
			connected := resp.Msg.GetConnectedToControlPlane()
			r.DaemonReachable = true
			r.ConnectedToControlPlane = &connected
			r.add(doctorCheck{Name: "daemon", Status: doctorOK,
				Detail: fmt.Sprintf("reachable; connected_to_control_plane=%t", connected)})
			return
		}
	}
	r.add(doctorCheck{Name: "daemon", Status: doctorWarn, Detail: fmt.Sprintf("unreachable: %v", err)})
}

func (r doctorReport) writeTable(out io.Writer, ui terminalUI) error {
	info := uiTable{ui: ui}
	info.field(ui.text("Profile", "配置档"), textCell(r.Profile))
	if r.Status != doctorFail {
		info.field(ui.text("Data directory", "数据目录"), textCell(r.DataDir))
		info.field(ui.text("Local sync mode", "本地同步模式"), textCell(r.LocalSyncMode))
		info.field(ui.text("Remote dispatch mode", "远程派发模式"), textCell(r.RemoteDispatchMode))
		info.field(ui.text("Max concurrent runs", "最大并行任务数"), fmt.Sprintf("%d", r.MaxConcurrentRuns))
		info.field(ui.text("Max remote concurrent runs", "最大远程并行任务数"), fmt.Sprintf("%d", r.MaxRemoteConcurrentRuns))
		info.field(ui.text("Runtime probe level", "运行时探测深度"), textCell(r.ProbeLevel))
	}
	info.row()
	if err := info.writeTo(out); err != nil {
		return err
	}
	checks := uiTable{ui: ui}
	checks.header(ui.text("CHECK", "检查项"), ui.text("STATUS", "状态"), ui.text("DETAIL", "详情"))
	for _, check := range r.Checks {
		checks.row(textCell(ui.doctorName(check.Name)), ui.status(check.Status), textCell(ui.doctorDetail(check)))
	}
	checks.field(ui.text("Summary", "汇总"), ui.status(r.Status))
	if err := checks.writeTo(out); err != nil || len(r.ConfigProvenance) == 0 {
		return err
	}
	entries := uiTable{ui: ui}
	entries.row()
	entries.header(ui.text("CONFIG KEY", "配置项"), ui.text("VALUE", "生效值"), ui.text("SOURCE", "来源"), ui.text("ENV VAR", "环境变量"))
	for _, entry := range r.ConfigProvenance {
		value := entry.Value
		if value == "" {
			value = `""`
		}
		entries.row(textCell(entry.Key), textCell(value), string(entry.Source), textCell(entry.EnvVar))
	}
	return entries.writeTo(out)
}

func (ui terminalUI) doctorName(name string) string {
	switch name {
	case "profile config":
		return ui.text(name, "配置档")
	case "docker CLI":
		return ui.text(name, "Docker 命令行")
	case "docker daemon":
		return ui.text(name, "Docker 守护进程")
	case "runtime inventory":
		return ui.text(name, "运行时清单")
	case "workspace inventory":
		return ui.text(name, "工作区清单")
	case "lifecycle hooks":
		return ui.text(name, "生命周期钩子")
	case "daemon":
		return ui.text(name, "守护进程")
	default:
		if runtime, ok := strings.CutPrefix(name, "runtime/"); ok {
			return ui.text(name, "运行时/"+runtime)
		}
		return name
	}
}

func (ui terminalUI) doctorDetail(check doctorCheck) string {
	detail := check.Detail
	if ui.language != chinese {
		return detail
	}
	if detail == "loaded and validated" {
		return "已加载并校验"
	}
	for _, prefix := range []struct{ en, zh string }{
		{"unreachable: ", "不可达: "}, {"version check failed: ", "版本检查失败: "},
		{"reachable; connected_to_control_plane=", "可达，控制面已连接="},
	} {
		if rest, ok := strings.CutPrefix(detail, prefix.en); ok {
			return prefix.zh + rest
		}
	}
	switch check.Name {
	case "runtime inventory":
		return strings.Replace(detail, " registered", " 项已注册", 1)
	case "lifecycle hooks":
		return strings.Replace(detail, " configured", " 项已配置", 1)
	}
	if check.Runtime != nil {
		return strings.NewReplacer("; unavailable", "；不可用", "; authenticated", "；已认证",
			"; signed out", "；未认证", "; probe failed", "；探测失败", "; authentication unconfirmed", "；认证状态未确认").Replace(detail)
	}
	return detail
}
