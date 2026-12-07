package cli_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"agentd.dev/agentd/internal/cli"
	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/localnet"
	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/store/sqlite"
	"agentd.dev/agentd/internal/transport"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
)

func TestCLIWithRealDaemonAndWAL(t *testing.T) {
	cfg := config.Config{DataDir: t.TempDir(), Profile: "local"}
	server := httptest.NewServer(cliDaemonFixture(t, cfg).Handler())
	t.Cleanup(server.Close)

	assertCLIWALRoundTrip(t, server.URL, nil)
}

func TestCLIWithAuthenticatedUnixDaemon(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("requires Unix sockets")
	}
	t.Setenv("AGENTD_LOCAL_TOKEN", "")
	cfg := config.Config{DataDir: shortDaemonTestDir(t), Profile: "local", LocalAuth: true}
	configPath := writeDaemonTestConfig(t, cfg.DataDir, "auto")
	token, err := localnet.EnsureLocalToken(cfg.LocalTokenPath())
	if err != nil {
		t.Fatal(err)
	}
	addr := cfg.DefaultLocalSocketAddr()
	ln, _, err := localnet.Listen(addr)
	if err != nil {
		t.Fatal(err)
	}
	server := &http.Server{Handler: cliDaemonFixture(t, cfg).WithLocalAuthToken(token).Handler()}
	served := make(chan error, 1)
	go func() { served <- server.Serve(ln) }()
	t.Cleanup(func() {
		_ = server.Close()
		_ = ln.Close()
		if err := <-served; !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("serve exit: %v", err)
		}
	})

	profileArgs := []string{"--config", configPath}
	for _, entry := range []string{addr, "", "auto"} {
		out, _, err := execCLI(t, entry, nil, append(profileArgs, "status")...)
		if err != nil {
			t.Fatal(err)
		}
		mustContain(t, out, "machine", "local", "test-runtime")
	}
	assertCLIWALRoundTrip(t, addr, profileArgs)

	t.Setenv("AGENTD_LOCAL_TOKEN", "invalid-environment-token")
	if _, _, err := execCLI(t, addr, nil, "--config", configPath, "status"); connect.CodeOf(err) != connect.CodeUnauthenticated {
		t.Fatalf("invalid environment credential = %v", err)
	}
	if _, _, err := execCLI(t, addr, nil, "--config", configPath, "--token", token, "status"); err != nil {
		t.Fatalf("explicit token did not override environment: %v", err)
	}
	t.Setenv("AGENTD_LOCAL_TOKEN", token)
	if _, _, err := execCLI(t, addr, nil, "status"); err != nil {
		t.Fatalf("environment token without a profile file: %v", err)
	}
}

func TestCLIForegroundDaemonLocalFlags(t *testing.T) {
	t.Setenv("AGENTD_LOCAL_TOKEN", "")
	dir := shortDaemonTestDir(t)
	cfg := config.Config{DataDir: dir, Profile: filepath.Base(dir)}
	configPath := writeDaemonTestConfig(t, cfg.DataDir, "invalid://listen-override-required")
	daemon := cli.NewRootCmd()
	daemon.SetArgs([]string{"--config", configPath, "--profile", cfg.Profile, "daemon", "run", "--local", "--listen", "auto", "--local-auth"})
	var logs bytes.Buffer
	daemon.SetOut(&logs)
	daemon.SetErr(&logs)
	ctx, stop := context.WithCancel(t.Context())
	done := make(chan struct{})
	var runErr error
	go func() {
		defer close(done)
		runErr = daemon.ExecuteContext(ctx)
	}()
	t.Cleanup(func() {
		stop()
		select {
		case <-done:
		case <-time.After(12 * time.Second):
			t.Error("foreground daemon did not stop")
		}
	})

	httpClient, base, err := localnet.NewHTTPClient(cfg.DefaultLocalSocketAddr())
	if err != nil {
		t.Fatal(err)
	}
	defer httpClient.CloseIdleConnections()
	httpClient.Timeout = 500 * time.Millisecond
	timeout := time.NewTimer(10 * time.Second)
	defer timeout.Stop()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
waitForServe:
	for {
		select {
		case <-done:
			t.Fatalf("foreground daemon exited during startup: %v; %s", runErr, logs.String())
		case <-timeout.C:
			t.Fatal("foreground daemon did not become ready")
		case <-ticker.C:
			resp, err := httpClient.Get(base + "/healthz")
			if err == nil {
				resp.Body.Close()
				if resp.StatusCode == http.StatusOK {
					break waitForServe
				}
			}
		}
	}
	token, err := localnet.ReadLocalToken(cfg.LocalTokenPath())
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := execCLI(t, "auto", nil, "--config", configPath, "--profile", cfg.Profile, "--token", "invalid", "status"); connect.CodeOf(err) != connect.CodeUnauthenticated {
		t.Fatalf("--local-auth did not reject bad token: %v", err)
	}
	if _, _, err := execCLI(t, "auto", nil, "--config", configPath, "--profile", cfg.Profile, "status"); err != nil {
		t.Fatalf("status using the generated profile token: %v", err)
	}
	stop()
	select {
	case <-done:
		if runErr != nil || !strings.Contains(logs.String(), "authentication active") || strings.Contains(logs.String(), token) {
			t.Fatalf("unexpected foreground daemon exit (%v) or authentication logging", runErr)
		}
	case <-time.After(12 * time.Second):
		t.Fatal("foreground daemon did not stop")
	}
	if runtime.GOOS != "windows" {
		if _, err := os.Lstat(cfg.SocketPath()); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("socket remained after daemon shutdown: %v", err)
		}
	}
}

func shortDaemonTestDir(t *testing.T) string {
	t.Helper()
	base := ""
	if runtime.GOOS != "windows" {
		base = "/tmp"
	}
	dir, err := os.MkdirTemp(base, "ad-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func writeDaemonTestConfig(t *testing.T, dir, addr string) string {
	t.Helper()
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, fmt.Appendf(nil, "data_dir: %q\nlisten_addr: %q\n", dir, addr), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func cliDaemonFixture(t *testing.T, cfg config.Config) *transport.DaemonServer {
	t.Helper()
	store, err := sqlite.Open(t.Context(), cfg.StateDBPath())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })

	runtimes := spi.NewRuntimeRegistry()
	runtimes.MustRegister(cliFakeDriver{})
	kernel := core.NewKernel(runtimes, spi.NewWorkspaceRegistry(agentdv1.WorkspaceMode_WORKSPACE_MODE_LOCAL_DIR), store, nil)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := kernel.Shutdown(ctx); err != nil {
			t.Error(err)
		}
	})
	return transport.NewDaemonServer(cfg, "machine", kernel)
}

func assertCLIWALRoundTrip(t *testing.T, addr string, flags []string) {
	t.Helper()
	out, _, err := execCLI(t, addr, nil, append(flags, "run", "--runtime", "test-runtime", "--run-id", "persistent-run", "ping")...)
	if err != nil {
		t.Fatal(err)
	}
	mustContain(t, out, "fake reply: ping", "[turn ended]")
	out, _, err = execCLI(t, addr, nil, append(flags, "watch", "persistent-run", "--after-seq", "1", "--json")...)
	if err != nil {
		t.Fatal(err)
	}
	records := decodeRecords(t, out)
	if len(records) != 3 || records[0].GetSeq() != 2 || records[1].GetSeq() != 3 || records[2].GetSeq() != 4 ||
		records[0].GetSemanticEvent().GetText() != "fake reply: ping" ||
		records[2].GetControlEvent().GetKind() != agentdv1.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL ||
		records[2].GetControlEvent().GetRunState() != agentdv1.RunState_RUN_STATE_SUCCEEDED {
		t.Fatalf("unexpected WAL replay: %v", records)
	}
}

type cliFakeDriver struct{}

func (cliFakeDriver) ID() string { return "test-runtime" }
func (cliFakeDriver) Family() agentdv1.ProtocolFamily {
	return agentdv1.ProtocolFamily_PROTOCOL_FAMILY_ACP
}
func (cliFakeDriver) Source() string { return "test" }
func (d cliFakeDriver) Probe(context.Context, agentdv1.ProbeLevel) (*agentdv1.RuntimeDescriptor, error) {
	return &agentdv1.RuntimeDescriptor{RuntimeId: d.ID(), Installed: true}, nil
}
func (cliFakeDriver) OpenSession(_ context.Context, req spi.OpenRequest) (spi.RuntimeSession, error) {
	events := make(chan *agentdv1.RecordEnvelope, 2)
	events <- textRecord(0, "fake reply: "+req.Spec.GetPrompt())
	events <- controlRecord(0, &agentdv1.ControlEvent{
		Kind: agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, InputId: req.Spec.GetInputId(),
		RunState: agentdv1.RunState_RUN_STATE_SUCCEEDED,
	})
	close(events)
	return cliFakeSession{events: events}, nil
}

type cliFakeSession struct {
	spi.RuntimeSession
	events <-chan *agentdv1.RecordEnvelope
}

func (s cliFakeSession) Events() <-chan *agentdv1.RecordEnvelope { return s.events }
func (cliFakeSession) StreamID() string                          { return "fake-runtime-stream" }
func (cliFakeSession) NativeSessionHandle() string               { return "fake-native-session" }
func (cliFakeSession) Close(context.Context, bool) agentdv1.CleanupState {
	return agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED
}
