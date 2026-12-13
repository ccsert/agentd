package service

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"testing"
	"time"

	kservice "github.com/kardianos/service"
)

// Opt in only on a developer Mac. Generate the actual job via the service
// library, move it out of the login directory before loading it, and bind
// only the disposable profile in the user's current GUI session.
func TestLaunchdProfileRecovery(t *testing.T) {
	binary := os.Getenv("AGENTD_TEST_LAUNCHD_BINARY")
	if binary == "" {
		t.Skip("set AGENTD_TEST_LAUNCHD_BINARY to the absolute path of a local build")
	}
	if !filepath.IsAbs(binary) || os.Getuid() == 0 {
		t.Fatal("requires an absolute binary path and a non-root GUI session")
	}
	who, err := user.Current()
	if err != nil {
		t.Fatal(err)
	}
	domain := "gui/" + who.Uid
	ctx, cancel := context.WithTimeout(t.Context(), 80*time.Second)
	defer cancel()
	launch := func(ctx context.Context, args ...string) error {
		return exec.CommandContext(ctx, "/bin/launchctl", args...).Run()
	}
	jobAbsent := func(ctx context.Context, label string) (bool, error) {
		err := launch(ctx, "print", label)
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		// launchctl print reports 113 for an unknown service in this domain.
		// A failed query alone must never count as successful removal.
		var exit *exec.ExitError
		if errors.As(err, &exit) && exit.ExitCode() == 113 {
			return true, nil
		}
		return false, err
	}
	if err := launch(ctx, "print", domain); err != nil {
		t.Fatalf("no GUI domain: %v", err)
	}
	dir, err := os.MkdirTemp("/tmp", "agd-session-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(dir); err != nil {
			t.Error(err)
		}
	})
	type status struct {
		Reachable bool
		MachineID string `json:"machine_id"`
		Started   string `json:"started_at"`
		Level     string `json:"heartbeat_probe_level"`
		Endpoint  string
	}
	type job struct{ profile, service, path string }
	start := func(level string) job {
		t.Helper()
		var id [8]byte
		if _, err := rand.Read(id[:]); err != nil {
			t.Fatal(err)
		}
		profile := "test-" + hex.EncodeToString(id[:])
		data := filepath.Join(dir, profile)
		if err := os.Mkdir(data, 0700); err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(data, "config.yaml")
		if err := os.WriteFile(path, fmt.Appendf(nil, "listen_addr: auto\nlocal_auth: true\ndata_dir: %q\nheartbeat_probe_level: %s\n", data, level), 0600); err != nil {
			t.Fatal(err)
		}
		cfg := NewConfig(profile, path)
		cfg.Executable = binary
		cfg.Arguments = append(cfg.Arguments, "--local")
		cfg.EnvVars = map[string]string{"HOME": dir, "TMPDIR": dir, "PATH": "/usr/bin:/bin"}
		cfg.Option["LogDirectory"] = dir
		label := domain + "/" + cfg.Name
		src := filepath.Join(who.HomeDir, "Library", "LaunchAgents", cfg.Name+".plist")
		absent, err := jobAbsent(ctx, label)
		if err != nil {
			t.Fatalf("check temporary job %s: %v", label, err)
		}
		if _, err := os.Lstat(src); !errors.Is(err, os.ErrNotExist) || !absent {
			t.Fatal("refusing to touch an existing service")
		}
		svc, err := kservice.New(&program{}, cfg)
		if err != nil {
			t.Fatal(err)
		}
		if err := svc.Install(); err != nil {
			t.Fatal(err)
		}
		definition := filepath.Join(dir, cfg.Name+".plist")
		if err := os.Rename(src, definition); err != nil {
			if removeErr := os.Remove(src); removeErr != nil {
				t.Error(removeErr)
			}
			t.Fatal(err)
		}
		if err := launch(ctx, "bootstrap", domain, definition); err != nil {
			t.Fatalf("load temporary job: %v", err)
		}
		t.Cleanup(func() {
			c, stop := context.WithTimeout(context.Background(), 15*time.Second)
			defer stop()
			if err := launch(c, "bootout", label); err != nil {
				t.Errorf("remove %s: %v", label, err)
			}
			// bootout can return while the job is still unloading.
			for {
				gone, err := jobAbsent(c, label)
				if err != nil {
					t.Errorf("confirm removal of %s: %v", label, err)
					break
				}
				if gone {
					break
				}
				time.Sleep(50 * time.Millisecond)
			}
			if _, err := os.Lstat(src); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("unexpected login entry for %s", label)
			}
		})
		t.Logf("temporary job %s", label)
		return job{profile, label, path}
	}
	get := func(j job, previous string) status {
		t.Helper()
		limit := time.Now().Add(30 * time.Second)
		for ctx.Err() == nil && time.Now().Before(limit) {
			cmd := exec.CommandContext(ctx, binary, "--profile", j.profile, "--config", j.path, "--json", "daemon", "status")
			cmd.Env = []string{"HOME=" + dir, "TMPDIR=" + dir, "PATH=/usr/bin:/bin"}
			data, err := cmd.Output()
			var state status
			if err == nil && json.Unmarshal(data, &state) == nil && state.Reachable && state.MachineID != "" &&
				state.Endpoint != "" && state.Started != "" && state.Started != previous {
				return state
			}
			time.Sleep(150 * time.Millisecond)
		}
		t.Fatalf("service %s did not become ready", j.service)
		return status{}
	}
	a, b := start("models"), start("none")
	first, other := get(a, ""), get(b, "")
	if first.MachineID == other.MachineID || first.Endpoint == other.Endpoint || first.Level != "models" || other.Level != "none" {
		t.Fatal("profile identity or policy collision")
	}
	crash := time.Now()
	if err := launch(ctx, "kill", "SIGKILL", a.service); err != nil {
		t.Fatal(err)
	}
	if get(b, "") != other {
		t.Fatal("unrelated service changed during crash")
	}
	restored := get(a, first.Started)
	if restored.MachineID != first.MachineID || restored.Endpoint != first.Endpoint || restored.Level != first.Level || get(b, "") != other {
		t.Fatal("unexpected identity, policy or peer lifecycle change")
	}
	t.Logf("launchd automatically recovered one profile in %v with an uninterrupted peer", time.Since(crash))
}
