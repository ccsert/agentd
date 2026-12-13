//go:build darwin || linux

package chaos_test

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/localnet"
	"agentd.dev/agentd/internal/procgroup"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"golang.org/x/sync/errgroup"
)

type loadedDaemon struct {
	cmd       *exec.Cmd
	cfg       config.Config
	level     pb.ProbeLevel
	id, token string
}

// TestDaemonProfileLoad exercises the actual daemon binary and repeatedly
// drops all clients, so idle descriptor counts are comparable across waves.
func TestDaemonProfileLoad(t *testing.T) {
	bin := os.Getenv("AGENTD_TEST_PROFILE_BINARY")
	if bin == "" {
		t.Skip("set AGENTD_TEST_PROFILE_BINARY to the absolute path of a local build")
	}
	if !filepath.IsAbs(bin) {
		t.Fatal("expected an absolute binary path")
	}
	const workers, waves, requests = 8, 60, 32
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	root := chaosProfileTempDir(t)
	profiles := []*loadedDaemon{
		startLoadedDaemon(t, ctx, bin, root, "alpha", "models", pb.ProbeLevel_PROBE_LEVEL_MODELS),
		startLoadedDaemon(t, ctx, bin, root, "beta", "none", pb.ProbeLevel_PROBE_LEVEL_UNSPECIFIED),
	}
	if profiles[0].id == profiles[1].id || profiles[0].token == profiles[1].token {
		t.Fatal("shared daemon identity")
	}
	var baseline [2]int
	for wave := 0; wave < waves; wave++ {
		group, work := errgroup.WithContext(ctx)
		for _, d := range profiles {
			for range workers {
				group.Go(func() error { return d.requestBatch(work, requests) })
			}
		}
		if err := group.Wait(); err != nil {
			t.Fatalf("wave %d: %v", wave, err)
		}
		// Each batch closes idle transports before returning. Sample after
		// quiescence, including several intermediate points for trend analysis.
		time.Sleep(500 * time.Millisecond)
		if wave == 0 || (wave+1)%10 == 0 {
			for i, d := range profiles {
				current := openDescriptorCount(t, ctx, d.cmd.Process.Pid)
				if wave == 0 {
					baseline[i] = current
				}
				t.Logf("profile=%s wave=%d idle_fds=%d", d.cfg.Profile, wave+1, current)
				// A sustained leak of one descriptor per wave must be detected
				// even with a small allowance for transient runtime descriptors.
				if current > baseline[i]+workers {
					t.Fatalf("idle descriptors increased from %d to %d", baseline[i], current)
				}
			}
		}
	}
	t.Logf("profiles=%d concurrent=%d requests=%d", len(profiles), workers*len(profiles), waves*workers*requests*len(profiles))
}

func startLoadedDaemon(t *testing.T, ctx context.Context, bin, root, name, policy string, level pb.ProbeLevel, extraEnv ...string) *loadedDaemon {
	t.Helper()
	data := filepath.Join(root, name)
	if err := os.Mkdir(data, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(data, "config.yaml")
	if err := os.WriteFile(path, fmt.Appendf(nil, "data_dir: %q\nlisten_addr: auto\nlocal_auth: true\nheartbeat_probe_level: %s\n", data, policy), 0600); err != nil {
		t.Fatal(err)
	}
	processCtx, terminate := context.WithTimeout(context.Background(), 4*time.Minute)
	t.Cleanup(terminate)
	cmd := exec.CommandContext(processCtx, bin, "--config", path, "--profile", name, "daemon", "run", "--local")
	cmd.Env = []string{"PATH=/usr/bin:/bin", "HOME=" + root, "TMPDIR=" + root}
	cmd.Env = append(cmd.Env, extraEnv...)
	cmd.Dir = data
	procgroup.Configure(cmd)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	d := &loadedDaemon{cmd: cmd, cfg: config.Config{Profile: name, DataDir: data}, level: level}
	t.Cleanup(func() {
		_ = cmd.Process.Signal(syscall.SIGTERM)
		timer := time.AfterFunc(15*time.Second, terminate)
		err := cmd.Wait()
		timer.Stop()
		if err != nil {
			t.Errorf("%s did not drain: %v", name, err)
		}
		assertProfileFileGone(t, d.cfg.SocketPath())
		assertProfileFileGone(t, d.cfg.StateDBPath()+"-wal")
	})
	for until := time.Now().Add(10 * time.Second); time.Now().Before(until) && ctx.Err() == nil; {
		var err error
		d.token, err = localnet.ReadLocalToken(d.cfg.LocalTokenPath())
		if err == nil && d.requestBatch(ctx, 1) == nil && d.id != "" {
			return d
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("profile %s not ready", name)
	return nil
}

func (d *loadedDaemon) requestBatch(ctx context.Context, count int) error {
	c, base, err := localnet.NewHTTPClient(d.cfg.DefaultLocalSocketAddr())
	if err != nil {
		return err
	}
	defer c.CloseIdleConnections()
	c.Timeout = 5 * time.Second
	client := agentdv1connect.NewDaemonServiceClient(c, base)
	for i := range count {
		if i%2 == 0 {
			status, err := client.GetStatus(ctx, chaosAuth(&pb.GetStatusRequest{SkipRuntimeProbe: true}, d.token))
			if err != nil {
				return err
			}
			m := status.Msg.GetMachine()
			if m.GetProfileName() != d.cfg.Profile || m.GetMachineId() == "" || status.Msg.HeartbeatProbeLevel == nil ||
				status.Msg.GetHeartbeatProbeLevel() != d.level || (d.id != "" && m.GetMachineId() != d.id) {
				return fmt.Errorf("unexpected identity or policy for %s", d.cfg.Profile)
			}
			if d.id == "" {
				d.id = m.MachineId
			} // Only the synchronous readiness call populates this field.
		} else {
			page, err := client.ListRuns(ctx, chaosAuth(&pb.ListRunsRequest{Limit: 10}, d.token))
			if err != nil {
				return err
			}
			if len(page.Msg.GetRuns()) != 0 {
				return fmt.Errorf("unexpected run in empty profile %s", d.cfg.Profile)
			}
		}
	}
	return nil
}

func openDescriptorCount(t *testing.T, ctx context.Context, pid int) int {
	t.Helper()
	if runtime.GOOS == "linux" {
		entries, err := os.ReadDir(fmt.Sprintf("/proc/%d/fd", pid))
		if err != nil {
			t.Fatal(err)
		}
		return len(entries)
	}
	data, err := exec.CommandContext(ctx, "/usr/sbin/lsof", "-nP", "-a", "-p", strconv.Itoa(pid), "-Ff").Output()
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	for line := range strings.SplitSeq(string(data), "\n") {
		if len(line) > 1 && line[0] == 'f' && line[1] >= '0' && line[1] <= '9' {
			count++
		}
	}
	if count == 0 {
		t.Fatal("no open descriptors found")
	}
	return count
}
