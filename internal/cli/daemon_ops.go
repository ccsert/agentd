package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"time"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/localnet"
	"agentd.dev/agentd/internal/service"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
	kservice "github.com/kardianos/service"
	"github.com/spf13/cobra"
)

const daemonLogMaxBytes int64 = 10 << 20

var errDaemonLogInUse = errors.New("daemon log is in use")

type rotatingLogWriter struct {
	mu           sync.Mutex
	path         string
	maxBytes     int64
	file         *os.File
	identity     os.FileInfo
	size         int64
	closed       bool
	renameActive func(string, string) error
}

func newRotatingLogWriter(path string, maxBytes int64) (*rotatingLogWriter, error) {
	if maxBytes <= 0 {
		return nil, errors.New("daemon log size limit must be positive")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	w := &rotatingLogWriter{path: path, maxBytes: maxBytes, renameActive: renameActiveDaemonLog}
	if err := w.open(); err != nil {
		return nil, err
	}
	return w, nil
}

// A foreground invocation may redirect stdout and stderr to the rotating log.
func composeDaemonLogOutput(out io.Writer, log *rotatingLogWriter) io.Writer {
	if file, ok := out.(*os.File); ok {
		output, outErr := file.Stat()
		target, logErr := log.file.Stat()
		if outErr == nil && logErr == nil && os.SameFile(output, target) {
			return log
		}
	}
	return daemonLogMirror{out: out, log: log}
}

type daemonLogMirror struct {
	out io.Writer
	log *rotatingLogWriter
}

// A closed foreground stream must not suppress the private daemon log.
// Likewise, keep the original output usable when a rotation fails.
func (m daemonLogMirror) Write(p []byte) (int, error) {
	logged, logErr := m.log.Write(p)
	sent, outErr := m.out.Write(p)
	n := min(logged, sent)
	if n < len(p) && logErr == nil && outErr == nil {
		return n, io.ErrShortWrite
	}
	return n, errors.Join(logErr, outErr)
}

func (w *rotatingLogWriter) open() error {
	if info, err := os.Lstat(w.path); err == nil && !info.Mode().IsRegular() {
		return fmt.Errorf("daemon log %q must be a regular file", w.path)
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	f, err := os.OpenFile(w.path, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o600)
	if err != nil {
		return err
	}
	info, err := f.Stat()
	if err == nil && !info.Mode().IsRegular() {
		err = fmt.Errorf("daemon log %q must be a regular file", w.path)
	}
	if err == nil {
		err = f.Chmod(0o600)
	}
	if err != nil {
		f.Close()
		return err
	}
	w.file, w.identity, w.size = f, info, info.Size()
	return nil
}

func (w *rotatingLogWriter) releaseFile() error {
	if w.file == nil {
		return nil
	}
	err := w.file.Close()
	w.file, w.identity = nil, nil
	return err
}

// Other writers and external rotation can change the size or replace the
// file. Refresh once per record and never append to a moved log.
func (w *rotatingLogWriter) refresh() error {
	if w.file != nil {
		current, err := os.Lstat(w.path)
		if err == nil && os.SameFile(w.identity, current) {
			w.size = current.Size()
			return nil
		}
		if err := w.releaseFile(); err != nil {
			return err
		}
	}
	return w.open()
}

func (w *rotatingLogWriter) rotate() (err error) {
	// Restore the append handle and refresh its size even if rotation fails.
	defer func() {
		if openErr := w.open(); openErr != nil {
			err = errors.Join(err, openErr)
		}
	}()
	if err := w.releaseFile(); err != nil {
		return err
	}
	if err := os.Rename(w.path+".1", w.path+".2"); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	err = w.renameActive(w.path, w.path+".1")
	if errors.Is(err, errDaemonLogInUse) {
		if copyErr := copyAndTruncateDaemonLog(w.path); copyErr != nil {
			return errors.Join(err, fmt.Errorf("copy and truncate daemon log: %w", copyErr))
		}
		return nil
	}
	return err
}

func copyAndTruncateDaemonLog(path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("daemon log %q must be a regular file", path)
	}
	src, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	defer src.Close()
	opened, err := src.Stat()
	if err != nil {
		return err
	}
	if !os.SameFile(info, opened) {
		return fmt.Errorf("daemon log %q changed during rotation", path)
	}

	backup, err := os.CreateTemp(filepath.Dir(path), ".agentd-log-*")
	if err != nil {
		return err
	}
	defer os.Remove(backup.Name())
	_, err = io.Copy(backup, src)
	if err == nil {
		err = backup.Sync()
	}
	if err := errors.Join(err, backup.Close()); err != nil {
		return err
	}
	// Publish a complete backup before truncating the file held by other handles.
	if err := os.Rename(backup.Name(), path+".1"); err != nil {
		return err
	}
	return src.Truncate(0)
}

func (w *rotatingLogWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return 0, os.ErrClosed
	}
	if err := w.refresh(); err != nil {
		return 0, err
	}
	written := 0
	for len(p) > 0 {
		// Keep normal log entries intact. An entry larger than the cap spans files.
		if w.size > 0 && int64(len(p)) > w.maxBytes-w.size {
			if err := w.rotate(); err != nil {
				return written, err
			}
		}
		n, err := w.file.Write(p[:min(int64(len(p)), w.maxBytes)])
		w.size += int64(n)
		written += n
		if err != nil {
			return written, err
		}
		p = p[n:]
	}
	return written, nil
}

func (w *rotatingLogWriter) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.closed = true
	return w.releaseFile()
}

type daemonStatusReport struct {
	Profile                 string `json:"profile"`
	ServiceStatus           string `json:"service_status"`
	Reachable               bool   `json:"reachable"`
	Endpoint                string `json:"endpoint"`
	DataDir                 string `json:"data_dir"`
	LogFile                 string `json:"log_file"`
	MachineID               string `json:"machine_id"`
	Version                 string `json:"version"`
	StartedAt               string `json:"started_at"`
	ConnectedToControlPlane bool   `json:"connected_to_control_plane"`
	ControlPlaneEndpoint    string `json:"control_plane_endpoint"`
	HeartbeatOnly           bool   `json:"heartbeat_only,omitempty"`
	HeartbeatProbeLevel     string `json:"heartbeat_probe_level,omitempty"`
	ActiveRunCount          int32  `json:"active_run_count"`
	Error                   string `json:"error"`
	statusRead              bool
}

func newDaemonStatusCmd(flags *globalFlags) *cobra.Command {
	return &cobra.Command{
		Use: "status", Short: "Show the OS service and live daemon status",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := config.Load(flags.profile, flags.configPath)
			if err != nil {
				return err
			}
			report := collectDaemonStatus(cmd.Context(), flags, cfg)
			if flags.jsonOut {
				return json.NewEncoder(cmd.OutOrStdout()).Encode(report)
			}
			ui := flags.outputUI(cmd)
			t := uiTable{ui: ui}
			t.field(ui.text("Profile", "配置档"), textCell(report.Profile))
			t.field(ui.text("OS service", "后台服务"), ui.status(report.ServiceStatus))
			t.field(ui.text("Reachable", "可达"), ui.health(report.Reachable))
			t.field(ui.text("Endpoint", "监听地址"), textCell(report.Endpoint))
			t.field(ui.text("Data dir", "数据目录"), textCell(report.DataDir))
			t.field(ui.text("Log file", "日志文件"), textCell(report.LogFile))
			if report.statusRead {
				t.field(ui.text("Machine", "机器"), ui.paint(dim, textCell(report.MachineID)))
				t.field(ui.text("Version", "版本"), textCell(report.Version))
				t.field(ui.text("Started at", "启动时间"), ui.paint(dim, textCell(report.StartedAt)))
				t.field(ui.text("Connected to control plane", "已连接控制面"), ui.connection(report.ConnectedToControlPlane))
				t.field(ui.text("Control plane endpoint", "控制面地址"), textCell(report.ControlPlaneEndpoint))
				if report.HeartbeatOnly {
					t.field(ui.text("Connection mode", "连接模式"), "heartbeat_only")
				}
				if report.HeartbeatProbeLevel != "" {
					t.field(ui.text("Heartbeat probe level", "心跳探测级别"), report.HeartbeatProbeLevel)
				}
				t.field(ui.text("Active runs", "活跃任务"), fmt.Sprintf("%d", report.ActiveRunCount))
			}
			if report.Error != "" {
				t.field(ui.paint(red, ui.text("Error", "错误")), textCell(report.Error))
			}
			return t.writeTo(cmd.OutOrStdout())
		},
	}
}

func collectDaemonStatus(ctx context.Context, flags *globalFlags, cfg config.Config) daemonStatusReport {
	status, serviceErr := osServiceStatus(flags.profile)
	report := probeDaemonStatus(ctx, flags, cfg, 2*time.Second)
	report.ServiceStatus = status
	report.Profile = cfg.Profile
	if serviceErr != nil {
		message := fmt.Sprintf("inspect OS service: %v", serviceErr)
		if report.Error != "" {
			message += "; " + report.Error
		}
		report.Error = message
	}
	return report
}

func probeDaemonStatus(ctx context.Context, flags *globalFlags, cfg config.Config, timeout time.Duration) daemonStatusReport {
	report := daemonStatusReport{
		Profile: cfg.Profile, DataDir: cfg.DataDir, LogFile: cfg.EffectiveLogFilePath(),
		ControlPlaneEndpoint: cfg.ControlPlaneEndpoint,
	}
	var httpClient *http.Client
	var baseURL string
	client, endpoint, probeErr := flags.daemonClientWithConfig(&cfg, func(addr string) (*http.Client, string, error) {
		var err error
		httpClient, baseURL, err = localnet.NewHTTPClient(addr)
		return httpClient, baseURL, err
	})
	if httpClient != nil {
		defer httpClient.CloseIdleConnections()
	}
	report.Endpoint = endpoint
	if probeErr == nil {
		probeCtx, cancel := context.WithTimeout(ctx, timeout)
		resp, err := client.GetStatus(probeCtx, connect.NewRequest(&agentdv1.GetStatusRequest{SkipRuntimeProbe: true}))
		cancel()
		probeErr = err
		if err == nil {
			report.Reachable, report.statusRead = true, true
			report.Profile = resp.Msg.GetMachine().GetProfileName()
			report.MachineID = resp.Msg.GetMachine().GetMachineId()
			report.Version = resp.Msg.GetMachine().GetAgentdVersion()
			report.ActiveRunCount = resp.Msg.GetActiveRunCount()
			report.ConnectedToControlPlane = resp.Msg.GetConnectedToControlPlane()
			report.ControlPlaneEndpoint = resp.Msg.GetControlPlaneEndpoint()
			report.HeartbeatOnly = resp.Msg.GetMachine().GetHeartbeatOnly()
			report.HeartbeatProbeLevel = liveHeartbeatProbeLevel(resp.Msg)
			if started := resp.Msg.GetStartedAt(); started != nil {
				report.StartedAt = started.AsTime().Format(time.RFC3339Nano)
			}
		}
	}
	if probeErr != nil {
		report.Reachable = localDaemonHealthy(ctx, endpoint, httpClient, baseURL)
		report.Error = fmt.Sprintf("probe daemon: %v", probeErr)
	}
	return report
}

// GetStatus can stall while probing installed runtimes. Confirm the local
// listener separately before reporting that a failed RPC means it is down.
func localDaemonHealthy(ctx context.Context, addr string, client *http.Client, baseURL string) bool {
	endpoint, err := localnet.ParseEndpoint(addr)
	if err != nil || !endpoint.IsLocal() || client == nil {
		return false
	}
	ctx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/healthz", nil)
	if err != nil {
		return false
	}
	resp, err := client.Transport.RoundTrip(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return false
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4))
	return err == nil && string(body) == "ok\n"
}

func osServiceStatus(profile string) (string, error) {
	svc, err := service.New(profile, "", func(context.Context) error { return nil })
	if err != nil {
		return "unknown", err
	}
	status, err := svc.Status()
	switch {
	case errors.Is(err, kservice.ErrNotInstalled):
		return "not_installed", nil
	case err != nil:
		return "unknown", err
	case status == kservice.StatusRunning:
		return "running", nil
	case status == kservice.StatusStopped:
		return "stopped", nil
	default:
		return "unknown", nil
	}
}
