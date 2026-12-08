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
	"text/tabwriter"
	"time"

	"agentd.dev/agentd/internal/app"
	"agentd.dev/agentd/internal/config"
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
	Status                  string        `json:"status"`
	Profile                 string        `json:"profile"`
	DataDir                 string        `json:"data_dir,omitempty"`
	LocalSyncMode           string        `json:"local_sync_mode,omitempty"`
	RemoteDispatchMode      string        `json:"remote_dispatch_mode,omitempty"`
	MaxConcurrentRuns       int           `json:"max_concurrent_runs,omitempty"`
	MaxRemoteConcurrentRuns int           `json:"max_remote_concurrent_runs,omitempty"`
	ProbeLevel              string        `json:"probe_level"`
	DaemonReachable         bool          `json:"daemon_reachable"`
	ConnectedToControlPlane *bool         `json:"connected_to_control_plane,omitempty"`
	Checks                  []doctorCheck `json:"checks"`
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
	Authenticated *bool  `json:"authenticated,omitempty"`
}

func newDoctorCmd(flags *globalFlags) *cobra.Command {
	var deep bool
	cmd := &cobra.Command{
		Use: "doctor", Short: "Check profile configuration, tools, runtimes, and daemon connectivity",
		Args: cobra.NoArgs, SilenceUsage: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			ctx, cancel := interruptContext(cmd)
			defer cancel()
			report, configErr := diagnose(ctx, flags, deep)
			if report.Status == doctorFail && configErr == nil {
				configErr = errors.New("doctor checks failed")
			}
			out := cmd.OutOrStdout()
			if flags.jsonOut {
				enc := json.NewEncoder(out)
				enc.SetIndent("", "  ")
				return errors.Join(configErr, enc.Encode(report))
			}
			return errors.Join(configErr, report.writeTable(out))
		},
	}
	cmd.Flags().BoolVar(&deep, "deep", false, "probe runtime account and handshake health")
	return cmd
}

func diagnose(ctx context.Context, flags *globalFlags, deep bool) (doctorReport, error) {
	level := agentdv1.ProbeLevel_PROBE_LEVEL_LOCAL
	if deep {
		level = agentdv1.ProbeLevel_PROBE_LEVEL_ACCOUNT
	}
	report := doctorReport{Status: doctorOK, Profile: flags.profile, ProbeLevel: level.String()}
	// Load validates the resolved profile via Config.Validate.
	cfg, err := config.Load(flags.profile, flags.configPath)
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
	report.checkDaemon(ctx, flags)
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
			ID: runtime.GetRuntimeId(), Source: runtime.GetSource(), Version: runtime.GetVersion(),
			Family: enumLabel(runtime.GetProtocolFamily(), "PROTOCOL_FAMILY_"), Installed: runtime.GetInstalled(),
		}
		check := doctorCheck{
			Name: "runtime/" + rt.ID, Status: doctorOK, Runtime: rt,
			Detail: fmt.Sprintf("%s (%s)", rt.Family, rt.Source),
		}
		if rt.Version != "" {
			check.Detail += " " + rt.Version
		}
		switch {
		case !rt.Installed:
			check.Status = doctorWarn
			check.Detail += "; unavailable"
		case level == agentdv1.ProbeLevel_PROBE_LEVEL_ACCOUNT:
			authenticated := runtime.GetAuthenticated()
			rt.Authenticated = &authenticated
			if authenticated {
				check.Detail += "; authenticated"
			} else {
				check.Status = doctorWarn
				check.Detail += "; authentication unconfirmed"
			}
		}
		r.add(check)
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

func (r *doctorReport) checkDaemon(ctx context.Context, flags *globalFlags) {
	client, err := flags.daemonClient()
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

func (r doctorReport) writeTable(out io.Writer) error {
	w := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	fmt.Fprintf(w, "Profile\t%s\n", r.Profile)
	if r.Status != doctorFail {
		fmt.Fprintf(w, "Data directory\t%s\nLocal sync mode\t%s\nRemote dispatch mode\t%s\n"+
			"Max concurrent runs\t%d\nMax remote concurrent runs\t%d\nRuntime probe level\t%s\n",
			r.DataDir, r.LocalSyncMode, r.RemoteDispatchMode, r.MaxConcurrentRuns, r.MaxRemoteConcurrentRuns, r.ProbeLevel)
	}
	fmt.Fprintln(w, "\nCHECK\tSTATUS\tDETAIL")
	for _, check := range r.Checks {
		fmt.Fprintf(w, "%s\t%s\t%s\n", check.Name, check.Status, check.Detail)
	}
	fmt.Fprintf(w, "Summary\t%s\n", r.Status)
	return w.Flush()
}
