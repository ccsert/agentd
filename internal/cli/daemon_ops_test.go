package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/localnet"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestRotatingLogWriter(t *testing.T) {
	path := filepath.Join(t.TempDir(), "logs", "agentd.log")
	writer, err := newRotatingLogWriter(path, 8)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = writer.Close() })
	for _, line := range []string{"aa\n", "bbb\n", "cccc\n", "dddd\n", "eeee\n"} {
		appendDaemonLog(t, writer, line)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Write([]byte("closed")); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("write after close = %v", err)
	}
	wantFiles := map[string]string{"": "eeee\n", ".1": "dddd\n", ".2": "cccc\n"}
	for suffix, want := range wantFiles {
		got, err := os.ReadFile(path + suffix)
		if err != nil || string(got) != want {
			t.Fatalf("%s = %q, %v; want %q", path+suffix, got, err, want)
		}
		assertLogMode(t, path+suffix, 0o600)
	}
	assertLogMode(t, filepath.Dir(path), 0o700)
	entries, err := os.ReadDir(filepath.Dir(path))
	if err != nil || len(entries) != len(wantFiles) {
		t.Fatalf("rotated files = %v, %v", entries, err)
	}

	writer, err = newRotatingLogWriter(path, 8)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	appendDaemonLog(t, writer, "123\n456\n9")
	got, err := os.ReadFile(path)
	if err != nil || string(got) != "9" {
		t.Fatalf("log after oversized write = %q, %v", got, err)
	}
	got, err = os.ReadFile(path + ".1")
	if err != nil || string(got) != "123\n456\n" {
		t.Fatalf("backup after oversized write = %q, %v", got, err)
	}
}

func TestRotatingLogWriterCopiesInUseLog(t *testing.T) {
	path := filepath.Join(t.TempDir(), "agentd.log")
	writer, err := newRotatingLogWriter(path, 12)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	writer.renameActive = func(string, string) error { return errDaemonLogInUse }

	const initial = "old line\n"
	const replacement = "replacement\n"
	const later = "later\n"
	appendDaemonLog(t, writer, initial)
	file, info, err := openDaemonLog(path)
	if err != nil {
		t.Fatal(err)
	}
	cursor := logCursor{file: file, offset: info.Size(), marker: []byte(initial)}
	defer func() { cursor.file.Close() }()
	var followed []string
	emit := func(line string) error {
		followed = append(followed, line)
		return nil
	}

	// The new log regrows beyond the old offset before the follower polls.
	for _, line := range []string{replacement, later} {
		appendDaemonLog(t, writer, line)
		if err := cursor.poll(path, emit); err != nil {
			t.Fatal(err)
		}
	}
	if got := followed; !slices.Equal(got, []string{replacement, later}) {
		t.Fatalf("followed = %q", got)
	}
	current, err := os.Stat(path)
	if err != nil || !os.SameFile(info, current) {
		t.Fatalf("active log was replaced: %v", err)
	}
	for suffix, want := range map[string]string{"": later, ".1": replacement, ".2": initial} {
		got, err := os.ReadFile(path + suffix)
		if err != nil || string(got) != want {
			t.Fatalf("%s = %q, %v; want %q", path+suffix, got, err, want)
		}
		assertLogMode(t, path+suffix, 0o600)
	}
}

func appendDaemonLog(t *testing.T, writer *rotatingLogWriter, text string) {
	t.Helper()
	if n, err := writer.Write([]byte(text)); err != nil || n != len(text) {
		t.Fatalf("write = %d, %v", n, err)
	}
}

func assertLogMode(t *testing.T, path string, want os.FileMode) {
	t.Helper()
	if runtime.GOOS == "windows" {
		return
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Mode().Perm(); got != want {
		t.Errorf("%s permissions = %04o, want %04o", path, got, want)
	}
}

type daemonOpsStatusServer struct {
	agentdv1connect.UnimplementedDaemonServiceHandler
	token string
	stall bool
}

func (s daemonOpsStatusServer) GetStatus(ctx context.Context, req *connect.Request[pb.GetStatusRequest]) (*connect.Response[pb.GetStatusResponse], error) {
	if req.Header().Get("Authorization") != "Bearer "+s.token {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("missing profile token"))
	}
	if s.stall {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return connect.NewResponse(&pb.GetStatusResponse{
		Machine:   &pb.MachineDescriptor{MachineId: "machine-fixture", AgentdVersion: "v0.18.0"},
		StartedAt: &timestamppb.Timestamp{Seconds: 1735787045}, ConnectedToControlPlane: true,
		ControlPlaneEndpoint: "https://live.example.test", ActiveRunCount: 3,
	}), nil
}

func TestDaemonStatusCLI(t *testing.T) {
	for _, key := range []string{"AGENTD_ENDPOINT", "AGENTD_LOCAL_TOKEN", "AGENTD_RUN_TOKEN"} {
		t.Setenv(key, "")
	}
	dataDir := t.TempDir()
	token, err := localnet.EnsureLocalToken((config.Config{DataDir: dataDir}).LocalTokenPath())
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	rpcPath, rpc := agentdv1connect.NewDaemonServiceHandler(daemonOpsStatusServer{token: token})
	mux.Handle(rpcPath, rpc)
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	logPath := filepath.Join(dataDir, "custom", "agentd.log")
	configPath := writeDaemonOpsConfig(t, fmt.Sprintf(
		"listen_addr: %q\ndata_dir: %q\nlog_file: %q\ncontrol_plane_endpoint: https://configured.example.test\n",
		server.URL, dataDir, logPath))
	args := []string{"--profile", "daemon-ops-fixture", "--config", configPath, "daemon", "status"}
	var report daemonStatusReport
	got, err := runDaemonOpsCLI(t, append(slices.Clone(args), "--json")...)
	if err != nil || json.Unmarshal([]byte(got), &report) != nil {
		t.Fatalf("status = %q, %v", got, err)
	}
	want := daemonStatusReport{
		Profile: "daemon-ops-fixture", ServiceStatus: report.ServiceStatus, Reachable: true,
		Endpoint: server.URL, DataDir: dataDir, LogFile: logPath, MachineID: "machine-fixture", Version: "v0.18.0",
		StartedAt: "2025-01-02T03:04:05Z", ConnectedToControlPlane: true, ControlPlaneEndpoint: "https://live.example.test",
		ActiveRunCount: 3,
	}
	if report.ServiceStatus == "unknown" {
		// Some platforms have no accessible service manager.
		want.Error = report.Error
	}
	if report != want || !slices.Contains([]string{"not_installed", "unknown", "stopped"}, report.ServiceStatus) {
		t.Fatalf("live report = %+v, want %+v", report, want)
	}
	got, err = runDaemonOpsCLI(t, args...)
	if err != nil || !strings.Contains(got, "OS service") || !strings.Contains(got, "machine-fixture") {
		t.Fatalf("human status = %q, %v", got, err)
	}

	server.Close()
	got, err = runDaemonOpsCLI(t, append(slices.Clone(args), "--json")...)
	if err != nil || json.Unmarshal([]byte(got), &report) != nil {
		t.Fatalf("unreachable status = %q, %v", got, err)
	}
	if report.Reachable || report.Endpoint != server.URL || report.MachineID != "" ||
		report.ControlPlaneEndpoint != "https://configured.example.test" || !strings.Contains(report.Error, "probe daemon:") {
		t.Fatalf("unreachable report = %+v", report)
	}
}

func TestDaemonStatusHealthFallback(t *testing.T) {
	mux := http.NewServeMux()
	rpcPath, rpc := agentdv1connect.NewDaemonServiceHandler(daemonOpsStatusServer{token: "test-token", stall: true})
	mux.Handle(rpcPath, rpc)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprintln(w, "ok")
	})
	server := httptest.NewServer(mux)
	defer server.Close()
	cfg := writeDaemonOpsConfig(t, fmt.Sprintf("listen_addr: %q\n", server.URL))
	out, err := runDaemonOpsCLI(t, "--profile", "daemon-ops-fixture", "--config", cfg, "--addr", server.URL,
		"--token", "test-token", "daemon", "status", "--json")
	var report daemonStatusReport
	if err != nil || json.Unmarshal([]byte(out), &report) != nil ||
		!report.Reachable || report.MachineID != "" || !strings.Contains(report.Error, "deadline_exceeded") {
		t.Fatalf("status after RPC timeout = %q, %v", out, err)
	}
}

func TestDaemonLogsCLI(t *testing.T) {
	path := filepath.Join(t.TempDir(), "agentd.log")
	cfg := writeDaemonOpsConfig(t, fmt.Sprintf("log_file: %q\n", path))
	args := []string{"--config", cfg, "daemon", "logs"}
	if _, err := runDaemonOpsCLI(t, args...); err == nil || !strings.Contains(err.Error(), "does not exist") || !strings.Contains(err.Error(), fmt.Sprintf("%q", path)) {
		t.Fatalf("missing log error = %v", err)
	}
	longLine := strings.Repeat("长", 24000)
	if err := os.WriteFile(path, []byte("first\nsecond\r\n\n"+longLine), 0o600); err != nil {
		t.Fatal(err)
	}
	out, err := runDaemonOpsCLI(t, append(slices.Clone(args), "-n", "3")...)
	if err != nil || out != "second\n\n"+longLine+"\n" {
		t.Fatalf("tail returned %d bytes, %v", len(out), err)
	}
	out, err = runDaemonOpsCLI(t, append(slices.Clone(args), "--lines", "2", "--json")...)
	var expected bytes.Buffer
	encoder := json.NewEncoder(&expected)
	for _, line := range []string{"", longLine} {
		if err := encoder.Encode(daemonLogLine{Line: line}); err != nil {
			t.Fatal(err)
		}
	}
	if err != nil || out != expected.String() {
		t.Fatalf("JSON tail returned %d bytes, %v", len(out), err)
	}
	out, err = runDaemonOpsCLI(t, append(slices.Clone(args), "-n", "0")...)
	if err != nil || out != "" {
		t.Fatalf("zero lines = %q, %v", out, err)
	}
	if _, err := runDaemonOpsCLI(t, append(slices.Clone(args), "-n", "-1")...); err == nil || !strings.Contains(err.Error(), "--lines") {
		t.Fatalf("negative line count error = %v", err)
	}
}

type daemonLogOutput chan string

func (out daemonLogOutput) Write(p []byte) (int, error) {
	out <- string(p)
	return len(p), nil
}

func TestDaemonLogsFollowCLI(t *testing.T) {
	path := filepath.Join(t.TempDir(), "agentd.log")
	cfg := writeDaemonOpsConfig(t, fmt.Sprintf("log_file: %q\n", path))
	writer, err := newRotatingLogWriter(path, 24)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	appendDaemonLog(t, writer, "initial\n")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	cmd := NewRootCmd()
	cmd.SetArgs([]string{"--config", cfg, "daemon", "logs", "-f", "-n", "1", "--json"})
	output := make(daemonLogOutput, 16)
	cmd.SetOut(output)
	var diagnostics bytes.Buffer
	cmd.SetErr(&diagnostics)
	done := make(chan error, 1)
	go func() { done <- cmd.ExecuteContext(ctx) }()

	expect := func(want string) {
		t.Helper()
		select {
		case out := <-output:
			var line daemonLogLine
			if json.Unmarshal([]byte(out), &line) != nil || line.Line != want {
				t.Fatalf("follow output = %q; want %q", out, want)
			}
		case err := <-done:
			t.Fatalf("follow exited: %v (%s)", err, &diagnostics)
		case <-ctx.Done():
			t.Fatalf("follow never emitted %q", want)
		}
	}
	expect("initial")
	appendDaemonLog(t, writer, "append")
	appendDaemonLog(t, writer, "ed\n")
	expect("appended")
	appendDaemonLog(t, writer, "after rotation\n")
	expect("after rotation")
	// Truncate in place and regrow beyond the previous offset before the next poll.
	if err := os.WriteFile(path, []byte("after truncation\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	expect("after truncation")
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("follow cancellation = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("follow did not stop after cancellation")
	}
}

func TestLogCursorDetectsTruncationDuringEmit(t *testing.T) {
	path := filepath.Join(t.TempDir(), "agentd.log")
	if err := os.WriteFile(path, []byte("after rotation\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	file, _, err := openDaemonLog(path)
	if err != nil {
		t.Fatal(err)
	}
	cursor := logCursor{file: file}
	defer func() { cursor.file.Close() }()
	var lines []string
	truncated := false
	emit := func(line string) error {
		lines = append(lines, strings.TrimSuffix(line, "\n"))
		if !truncated {
			truncated = true
			// Simulate in-place truncation + regrowth racing right after emit
			// (before cursor.read reaches EOF).
			if err := os.WriteFile(path, []byte("after truncation\n"), 0o600); err != nil {
				return err
			}
		}
		return nil
	}
	if err := cursor.poll(path, emit); err != nil {
		t.Fatalf("first poll: %v", err)
	}
	if err := cursor.poll(path, emit); err != nil {
		t.Fatalf("second poll: %v", err)
	}
	want := []string{"after rotation", "after truncation"}
	if !slices.Equal(lines, want) {
		t.Fatalf("emitted lines = %q; want %q", lines, want)
	}
	// Verify rolling 64-byte marker across >64B reads and subsequent truncation.
	longLine := strings.Repeat("a", 80)
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(longLine + "\n"); err != nil {
		f.Close()
		t.Fatal(err)
	}
	f.Close()
	if err := cursor.poll(path, emit); err != nil {
		t.Fatalf("third poll: %v", err)
	}
	if len(cursor.marker) != logMarkerBytes {
		t.Fatalf("marker len = %d; want %d", len(cursor.marker), logMarkerBytes)
	}
	replacement := strings.Repeat("b", 120)
	if err := os.WriteFile(path, []byte(replacement+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := cursor.poll(path, emit); err != nil {
		t.Fatalf("fourth poll: %v", err)
	}
	want = append(want, longLine, replacement)
	if !slices.Equal(lines, want) {
		t.Fatalf("emitted lines after long rewrite = %q; want %q", lines, want)
	}
}

func writeDaemonOpsConfig(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func runDaemonOpsCLI(t *testing.T, args ...string) (string, error) {
	t.Helper()
	var output, diagnostics bytes.Buffer
	cmd := NewRootCmd()
	cmd.SetArgs(args)
	cmd.SetOut(&output)
	cmd.SetErr(&diagnostics)
	err := cmd.ExecuteContext(t.Context())
	return output.String(), err
}

func TestRuntimeAuthLabel(t *testing.T) {
	tests := map[pb.RuntimeAuthState]string{
		pb.RuntimeAuthState_RUNTIME_AUTH_STATE_UNSPECIFIED:     "not_probed",
		pb.RuntimeAuthState_RUNTIME_AUTH_STATE_NOT_PROBED:      "not_probed",
		pb.RuntimeAuthState_RUNTIME_AUTH_STATE_AUTHENTICATED:   "authenticated",
		pb.RuntimeAuthState_RUNTIME_AUTH_STATE_UNAUTHENTICATED: "unauthenticated",
		pb.RuntimeAuthState_RUNTIME_AUTH_STATE_PROBE_FAILED:    "probe_failed",
		pb.RuntimeAuthState_RUNTIME_AUTH_STATE_UNKNOWN:         "unknown",
	}
	for state, want := range tests {
		if got := runtimeAuthLabel(state); got != want {
			t.Errorf("auth %v = %q, want %q", state, got, want)
		}
	}
}

func TestDaemonLogOutputDeDuplicatesSameFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "agentd.log")
	writer, err := newRotatingLogWriter(path, 16)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	redirected, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer redirected.Close()
	out := composeDaemonLogOutput(redirected, writer)
	for _, line := range []string{"one line\n", "next line\n"} {
		if _, err := io.WriteString(out, line); err != nil {
			t.Fatal(err)
		}
	}
	for file, want := range map[string]string{path: "next line\n", path + ".1": "one line\n"} {
		got, err := os.ReadFile(file)
		if err != nil || string(got) != want {
			t.Fatalf("log %s = %q, %v", file, got, err)
		}
	}
	var console bytes.Buffer
	if _, err := io.WriteString(composeDaemonLogOutput(&console, writer), "console\n"); err != nil {
		t.Fatal(err)
	}
	if console.String() != "console\n" {
		t.Fatalf("foreground output: %q", console.String())
	}
}
