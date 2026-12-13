package releaseupgrade

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"agentd.dev/agentd/internal/localnet"
	"agentd.dev/agentd/internal/procgroup"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/encoding/protojson"
)

type releaseProfile struct {
	home, data, config, workspace string
	env                           []string
}

func newReleaseProfile(t *testing.T) releaseProfile {
	t.Helper()
	// Keep the path short enough for the macOS Unix socket address limit.
	home, err := os.MkdirTemp("", "agd-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(home); err != nil {
			t.Errorf("remove test profile: %v", err)
		}
	})
	p := releaseProfile{
		home: home, data: filepath.Join(home, "state"),
		config: filepath.Join(home, "config.yaml"), workspace: filepath.Join(home, "work"),
	}
	runtimes := filepath.Join(home, "runtimes")
	for _, dir := range []string{p.data, p.workspace, runtimes} {
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	listenAddr := "auto"
	if runtime.GOOS == "windows" {
		// The v0.18.2 CLI can lose its streaming request on a named pipe
		// after StartRun. Use authenticated loopback for the archive rehearsal.
		listener, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listenAddr = listener.Addr().String()
		if err := listener.Close(); err != nil {
			t.Fatal(err)
		}
	}
	// JSON is accepted by the daemon's YAML loader and quotes Windows paths safely.
	writeJSONFile(t, p.config, map[string]any{
		"data_dir": p.data, "listen_addr": listenAddr, "local_auth": true,
		"runtimes_dir": runtimes, "default_workspace_mode": "local_dir",
		"allowed_workspace_roots": []string{p.workspace},
	})
	writeJSONFile(t, filepath.Join(runtimes, "release-acp.yaml"), map[string]any{
		"apiVersion": "agentd.dev/v1", "kind": "RuntimeManifest",
		"metadata": map[string]string{"id": "release-acp", "displayName": "Release ACP fixture"},
		"spec": map[string]any{
			"protocolFamily": "acp", "executable": executable,
			"args": []string{"-test.run=^TestReleaseACPFixture$"}, "envAllowlist": []string{fixtureEnv},
		},
	})
	for _, key := range []string{"SYSTEMROOT", "WINDIR", "COMSPEC", "TEMP", "TMP", "TMPDIR"} {
		if value, ok := os.LookupEnv(key); ok {
			p.env = append(p.env, key+"="+value)
		}
	}
	var masterKey [32]byte
	if _, err := rand.Read(masterKey[:]); err != nil {
		t.Fatal(err)
	}
	p.env = append(p.env, "HOME="+home, "USERPROFILE="+home, "PATH="+home, fixtureEnv+"=1", "AGENTD_MASTER_KEY="+hex.EncodeToString(masterKey[:]))
	return p
}

func writeJSONFile(t *testing.T, path string, value any) {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
}

func (p releaseProfile) command(ctx context.Context, binary string, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, binary, append([]string{"--config", p.config}, args...)...)
	cmd.Dir, cmd.Env = p.home, p.env
	procgroup.Configure(cmd)
	return cmd
}

func (p releaseProfile) callWithInput(ctx context.Context, binary, input string, args ...string) ([]byte, error) {
	cmd := p.command(ctx, binary, args...)
	if input != "" {
		cmd.Stdin = bytes.NewBufferString(input)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("agentd %v: %w: %s", args, err, stderr.String())
	}
	return out, nil
}

func (p releaseProfile) call(ctx context.Context, binary string, args ...string) ([]byte, error) {
	return p.callWithInput(ctx, binary, "", args...)
}

func (p releaseProfile) mustCall(t *testing.T, binary string, args ...string) []byte {
	t.Helper()
	return p.mustCallInput(t, binary, "", args...)
}

func (p releaseProfile) mustCallInput(t *testing.T, binary, input string, args ...string) []byte {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	data, err := p.callWithInput(ctx, binary, input, args...)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

type releaseDaemon struct {
	cmd       *exec.Cmd
	exited    chan struct{}
	log       *os.File
	machineID string
	stopped   bool
}

func (p releaseProfile) launch(t *testing.T, binary, version string) *releaseDaemon {
	t.Helper()
	log, err := os.CreateTemp(p.home, "daemon-*.log")
	if err != nil {
		t.Fatal(err)
	}
	cmd := p.command(context.Background(), binary, "daemon", "run", "--local")
	cmd.Stdout, cmd.Stderr = log, log
	if err := cmd.Start(); err != nil {
		_ = log.Close()
		t.Fatal(err)
	}
	if err := procgroup.Assign(cmd); err != nil {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		_ = log.Close()
		t.Fatal(err)
	}
	d := &releaseDaemon{cmd: cmd, exited: make(chan struct{}), log: log}
	go func() {
		if procgroup.ObserveExit(cmd) == nil {
			close(d.exited)
		}
	}()
	t.Cleanup(func() { d.stop(t) })
	if err := retry(t.Context(), 20*time.Second, func(ctx context.Context) error {
		data, err := p.call(ctx, binary, "--json", "status")
		if err != nil {
			return err
		}
		var status pb.GetStatusResponse
		if err := protojson.Unmarshal(data, &status); err != nil {
			return err
		}
		machine := status.GetMachine()
		if machine.GetAgentdVersion() != version || machine.GetMachineId() == "" || status.GetConnectedToControlPlane() {
			return fmt.Errorf("unexpected daemon status: %v", &status)
		}
		d.machineID = machine.GetMachineId()
		return nil
	}); err != nil {
		data, _ := os.ReadFile(log.Name())
		t.Fatalf("daemon %s did not become ready: %v\n%s", version, err, data)
	}
	return d
}

func (d *releaseDaemon) stop(t *testing.T) {
	t.Helper()
	d.waitForStop(t, false)
}

func (d *releaseDaemon) waitForStop(t *testing.T, crashed bool) {
	t.Helper()
	if d.stopped {
		return
	}
	d.stopped = true
	state := procgroup.TerminateOnExit(d.cmd, 5*time.Second, d.exited)
	if runtime.GOOS != "windows" {
		// Wait only after the Unix observer has released its use of Process.Pid.
		select {
		case <-d.exited:
		case <-time.After(5 * time.Second):
		}
	}
	err := d.cmd.Wait()
	_ = d.log.Close()
	state = procgroup.ConfirmAfterWait(d.cmd, state)
	// Windows can require job termination on a worker without a console.
	// The stopped DB and any remaining WAL are backed up together.
	var exitErr *exec.ExitError
	expectedExit := err == nil || (runtime.GOOS == "windows" && errors.As(err, &exitErr))
	if crashed {
		expectedExit = errors.As(err, &exitErr)
	}
	if state != pb.CleanupState_CLEANUP_STATE_CONFIRMED || !expectedExit {
		data, _ := os.ReadFile(d.log.Name())
		t.Fatalf("stop daemon: cleanup=%s, exit=%v\n%s", state, err, data)
	}
}

func copyProfileData(t *testing.T, from, to string) {
	t.Helper()
	if err := os.MkdirAll(to, 0o700); err != nil {
		t.Fatal(err)
	}
	err := filepath.WalkDir(from, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(from, path)
		if err != nil || rel == "." {
			return err
		}
		dest := filepath.Join(to, rel)
		if entry.IsDir() {
			return os.MkdirAll(dest, 0o700)
		}
		if !entry.Type().IsRegular() {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return writeProfileBackupFile(path, dest, data)
	})
	if err != nil {
		t.Fatal(err)
	}
}

func readReleaseLocalToken(t *testing.T, dir string) string {
	t.Helper()
	token, err := localnet.ReadLocalToken(filepath.Join(dir, "daemon.token"))
	if err != nil {
		t.Fatalf("read profile token: %v", err)
	}
	return token
}

func TestCopyProfileDataPreservesLocalToken(t *testing.T) {
	root := t.TempDir()
	source, backup := filepath.Join(root, "profile"), filepath.Join(root, "backup")
	want, err := localnet.EnsureLocalToken(filepath.Join(source, "daemon.token"))
	if err != nil {
		t.Fatal(err)
	}
	copyProfileData(t, source, backup)
	if readReleaseLocalToken(t, backup) != want {
		t.Fatal("backup changed the local daemon token")
	}
}

func retry(parent context.Context, limit time.Duration, check func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(parent, limit)
	defer cancel()
	ticks := time.NewTicker(100 * time.Millisecond)
	defer ticks.Stop()
	for {
		attempt, finish := context.WithTimeout(ctx, 2*time.Second)
		err := check(attempt)
		finish()
		if err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return err
		case <-ticks.C:
		}
	}
}
