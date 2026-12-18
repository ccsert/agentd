package cli

import (
	"cmp"
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"time"

	"agentd.dev/agentd/internal/app"
	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/localnet"
	"agentd.dev/agentd/internal/service"
	kservice "github.com/kardianos/service"
)

type connectReport struct {
	app.ConnectResult
	HeartbeatProbeLevel       string `json:"heartbeat_probe_level,omitempty"`
	DaemonHeartbeatProbeLevel string `json:"daemon_heartbeat_probe_level,omitempty"`
	DaemonRunning             bool   `json:"daemon_running"`
	DaemonEndpoint            string `json:"daemon_endpoint"`
	DaemonRestartRequired     bool   `json:"daemon_restart_required"`
	ServiceAction             string `json:"os_service_action,omitempty"`
	DaemonStartCommand        string `json:"daemon_start_command,omitempty"`
}

func inspectConnectedDaemon(ctx context.Context, flags *globalFlags, cfg config.Config, res app.ConnectResult) connectReport {
	report := connectReport{ConnectResult: res}
	// Read the published binding with the same environment precedence as a
	// new daemon. Enrollment defaults can differ from the original profile.
	if saved, err := config.Load(flags.profile, res.ConfigPath); err == nil {
		report.HeartbeatProbeLevel = saved.EffectiveHeartbeatProbeLevel()
		cfg.ListenAddr = saved.ListenAddr
	}
	localFlags := *flags
	localFlags.addr = strings.TrimSpace(cfg.ListenAddr)
	if localFlags.addr == "auto" {
		localFlags.addr = cfg.DefaultLocalSocketAddr()
	}
	if endpoint, err := localnet.ParseEndpoint(localFlags.addr); err == nil && endpoint.Network == "tcp" {
		host, port, _ := net.SplitHostPort(endpoint.Address)
		switch host {
		case "0.0.0.0":
			localFlags.addr = net.JoinHostPort("127.0.0.1", port)
		case "::":
			localFlags.addr = net.JoinHostPort("::1", port)
		}
	}
	cfg.ListenAddr = localFlags.addr
	if endpoint, err := localnet.ParseEndpoint(localFlags.addr); err == nil && endpoint.IsLocal() {
		status := probeDaemonStatus(ctx, &localFlags, cfg, 5*time.Second)
		if status.Reachable && (!status.statusRead || status.Profile == "" || status.Profile == cfg.Profile) {
			report.DaemonRunning = true
			if status.statusRead {
				report.DaemonEndpoint = status.ControlPlaneEndpoint
				report.DaemonHeartbeatProbeLevel = status.HeartbeatProbeLevel
			}
			// Older daemons omit the live level. Only the change made by this
			// invocation is observable in that case.
			previous := cmp.Or(report.DaemonHeartbeatProbeLevel, cfg.EffectiveHeartbeatProbeLevel())
			report.DaemonRestartRequired = !status.statusRead || report.DaemonEndpoint != res.Endpoint ||
				status.MachineID != res.MachineID || status.HeartbeatOnly != res.HeartbeatOnly || res.CredentialsChanged || previous != report.HeartbeatProbeLevel
		}
	}
	if !report.DaemonRunning || report.DaemonRestartRequired {
		report.DaemonStartCommand = connectedDaemonRunCommand(flags, res.Profile)
	}
	return report
}

func connectedDaemonRunCommand(flags *globalFlags, profile string) string {
	command := "agentd daemon run"
	if profile != "default" {
		command += " --profile " + quoteConnectArg(profile)
	}
	if flags.configPath != "" {
		command += " --config " + quoteConnectArg(flags.configPath)
	}
	return command
}

func quoteConnectArg(value string) string {
	return "'" + strings.ReplaceAll(value, "'", "'\\''") + "'"
}

func activateConnectedService(ctx context.Context, flags *globalFlags, report connectReport, out io.Writer) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	path, err := installConfigPath(flags.profile, flags.configPath)
	if err != nil {
		return "", err
	}
	svc, err := service.New(flags.profile, path, func(ctx context.Context) error {
		return runDaemon(ctx, flags, false, "", false, out)
	})
	if err != nil {
		return "", err
	}
	status, err := svc.Status()
	switch {
	case errors.Is(err, kservice.ErrNotInstalled):
		if err := svc.Install(); err != nil {
			return "", err
		}
		if report.DaemonRunning {
			return "registered", nil
		}
		// Some service managers start at install (for example launchd with RunAtLoad).
		if status, err := svc.Status(); err == nil && status == kservice.StatusRunning {
			return "installed", nil
		}
		return "installed", svc.Start()
	case err != nil:
		return "", err
	case status == kservice.StatusRunning:
		return "restarted", svc.Restart()
	default:
		if report.DaemonRunning {
			// The listener belongs to a foreground daemon. Leave its lifecycle to its owner.
			return "", nil
		}
		return "started", svc.Start()
	}
}
