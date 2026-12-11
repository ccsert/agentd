package cli_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"agentd.dev/agentd/internal/config"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

func doctorConfig(t *testing.T, extra string) (configPath, dataDir string) {
	t.Helper()
	root := t.TempDir()
	dataDir = filepath.Join(root, "profile-data")
	configPath = filepath.Join(root, "config.yaml")
	for key, value := range map[string]string{
		"AGENTD_DATA_DIR":     dataDir,
		"AGENTD_LOCAL_TOKEN":  "",
		"AGENTD_RUNTIMES_DIR": filepath.Join(root, "runtimes"),
		"AGENTD_PLUGINS_DIR":  filepath.Join(root, "plugins"),
		"PATH":                root,
	} {
		t.Setenv(key, value)
	}
	content := "remote_dispatch_mode: disabled\nmax_concurrent_runs: 5\nmax_remote_concurrent_runs: 2\n" + extra
	if err := os.WriteFile(configPath, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := os.Stat(dataDir); !os.IsNotExist(err) {
			t.Errorf("doctor changed profile state: stat error %v", err)
		}
	})
	return configPath, dataDir
}

type doctorOutput struct {
	Status           string                   `json:"status"`
	Profile          string                   `json:"profile"`
	DataDir          string                   `json:"data_dir"`
	LocalSyncMode    string                   `json:"local_sync_mode"`
	DispatchMode     string                   `json:"remote_dispatch_mode"`
	Slots            int                      `json:"max_concurrent_runs"`
	RemoteSlots      int                      `json:"max_remote_concurrent_runs"`
	ProbeLevel       string                   `json:"probe_level"`
	DaemonReachable  bool                     `json:"daemon_reachable"`
	ControlPlane     *bool                    `json:"connected_to_control_plane"`
	ConfigProvenance []config.ProvenanceEntry `json:"config_provenance"`
	Checks           []struct {
		Name   string `json:"name"`
		Status string `json:"status"`
		Detail string `json:"detail"`
	} `json:"checks"`
}

func parseDoctorOutput(t *testing.T, output string) doctorOutput {
	t.Helper()
	var report doctorOutput
	if err := json.Unmarshal([]byte(output), &report); err != nil {
		t.Fatalf("invalid doctor JSON %q: %v", output, err)
	}
	return report
}

func TestDoctorStoppedDaemon(t *testing.T) {
	cfg, dataDir := doctorConfig(t, "local_sync_mode: metadata_usage\n")
	server := httptest.NewServer(http.NotFoundHandler())
	server.Close()
	args := []string{"doctor", "--profile", "diagnostic", "--config", cfg}
	out, _, err := execCLI(t, server.URL, nil, args...)
	if err != nil {
		t.Fatal(err)
	}
	mustContain(t, out, "CHECK", "STATUS", "profile config", "OK", "git", "docker CLI", "docker daemon",
		"runtime/codex", "unreachable", "Summary", "WARN", "diagnostic", dataDir, "metadata_usage", "disabled")

	out, _, err = execCLI(t, server.URL, nil, append(args, "--json")...)
	if err != nil {
		t.Fatal(err)
	}
	r := parseDoctorOutput(t, out)
	if r.Status != "WARN" || r.DaemonReachable || r.ControlPlane != nil ||
		r.Profile != "diagnostic" || r.DataDir != dataDir || r.LocalSyncMode != "metadata_usage" ||
		r.DispatchMode != "disabled" || r.Slots != 5 || r.RemoteSlots != 2 || r.ProbeLevel != "PROBE_LEVEL_LOCAL" {
		t.Fatalf("unexpected doctor report: %s", out)
	}
}

func TestDoctorLiveDaemon(t *testing.T) {
	cfg, _ := doctorConfig(t, "")
	for _, connected := range []bool{false, true} {
		addr := serveCLI(t, &mockDaemon{status: &agentdv1.GetStatusResponse{ConnectedToControlPlane: connected}})
		out, _, err := execCLI(t, addr, nil, "doctor", "--config", cfg, "--json", "--deep")
		if err != nil {
			t.Fatal(err)
		}
		r := parseDoctorOutput(t, out)
		if !r.DaemonReachable || r.ControlPlane == nil || *r.ControlPlane != connected ||
			r.ProbeLevel != "PROBE_LEVEL_ACCOUNT" {
			t.Fatalf("unexpected connectivity result: %s", out)
		}
	}
}

func TestDoctorExplainConfig(t *testing.T) {
	cfg, _ := doctorConfig(t, "max_record_payload_bytes: 524288\n")
	t.Setenv("AGENTD_AUTO_GC_ENABLED", "false")
	t.Setenv("AGENTD_LOCAL_TOKEN", "must-not-appear-in-diagnostics")
	addr := serveCLI(t, &mockDaemon{status: &agentdv1.GetStatusResponse{}})
	args := []string{"doctor", "--config", cfg, "--explain-config"}
	out, _, err := execCLI(t, addr, nil, args...)
	if err != nil {
		t.Fatal(err)
	}
	mustContain(t, out, "CONFIG KEY", "VALUE", "SOURCE", "ENV VAR", "auto_gc_enabled", "AGENTD_AUTO_GC_ENABLED", "config_file", "524288", "default")
	out, _, err = execCLI(t, addr, nil, append(args, "--json")...)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(out, "must-not-appear-in-diagnostics") {
		t.Fatal("credential exposed in configuration provenance")
	}
	byKey := make(map[string]config.ProvenanceEntry)
	for _, entry := range parseDoctorOutput(t, out).ConfigProvenance {
		byKey[entry.Key] = entry
	}
	if e := byKey["auto_gc_enabled"]; e.Value != "false" || e.Source != config.SourceEnv || e.EnvVar != "AGENTD_AUTO_GC_ENABLED" {
		t.Fatalf("wrong environment provenance: %+v", e)
	}
	if e := byKey["max_record_payload_bytes"]; e.Value != "524288" || e.Source != config.SourceConfigFile {
		t.Fatalf("wrong file provenance: %+v", e)
	}
	if e := byKey["auto_gc_retention_days"]; e.Value != "14" || e.Source != config.SourceDefault {
		t.Fatalf("wrong default provenance: %+v", e)
	}
	out, _, err = execCLI(t, addr, nil, "doctor", "--config", cfg, "--json")
	if err != nil || strings.Contains(out, "config_provenance") {
		t.Fatalf("standard report unexpectedly includes provenance: %v, %s", err, out)
	}
}

func TestDoctorInvalidConfig(t *testing.T) {
	cfg, _ := doctorConfig(t, "local_sync_mode: invalid\n")
	args := []string{"doctor", "--config", cfg}
	out, _, err := execCLI(t, "", nil, args...)
	if err == nil {
		t.Fatal("invalid config must fail")
	}
	mustContain(t, err.Error(), "invalid config", "local_sync_mode")
	mustContain(t, out, "profile config", "FAIL", "local_sync_mode")

	out, _, err = execCLI(t, "", nil, append(args, "--json")...)
	if err == nil {
		t.Fatal("invalid config in JSON mode must fail")
	}
	report := parseDoctorOutput(t, out)
	if report.Status != "FAIL" || len(report.Checks) != 1 || report.Checks[0].Status != "FAIL" {
		t.Fatalf("invalid config report: %s", out)
	}
}

func TestDoctorToolVersions(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("test fixtures are executable POSIX scripts")
	}
	cfg, _ := doctorConfig(t, "")
	for name, script := range map[string]string{
		"git":    "test \"$*\" = '--version' && printf 'git version 2.51.0\\n'",
		"docker": "case \"$*\" in --version) printf 'Docker version 28.5.0\\n';; 'version --format {{.Server.Version}}') printf '28.5.1\\n';; *) exit 1;; esac",
	} {
		if err := os.WriteFile(filepath.Join(filepath.Dir(cfg), name), []byte("#!/bin/sh\n"+script+"\n"), 0700); err != nil {
			t.Fatal(err)
		}
	}
	addr := serveCLI(t, &mockDaemon{status: &agentdv1.GetStatusResponse{}})
	out, _, err := execCLI(t, addr, nil, "doctor", "--config", cfg, "--json")
	if err != nil {
		t.Fatal(err)
	}
	expected := map[string]string{"git": "git version 2.51.0", "docker CLI": "Docker version 28.5.0", "docker daemon": "28.5.1"}
	for _, check := range parseDoctorOutput(t, out).Checks {
		if want, ok := expected[check.Name]; ok {
			if check.Status != "OK" || check.Detail != want {
				t.Errorf("unexpected %s check: %+v", check.Name, check)
			}
			delete(expected, check.Name)
		}
	}
	if len(expected) != 0 {
		t.Fatalf("missing tool checks: %v", expected)
	}

	docker := filepath.Join(filepath.Dir(cfg), "docker")
	if err := os.WriteFile(docker, []byte("#!/bin/sh\nif test \"$1\" = '--version'; then printf 'Docker version 28.5.0\\n'; else exit 1; fi\n"), 0700); err != nil {
		t.Fatal(err)
	}
	out, _, err = execCLI(t, addr, nil, "doctor", "--config", cfg, "--json")
	if err != nil {
		t.Fatal(err)
	}
	for _, check := range parseDoctorOutput(t, out).Checks {
		if check.Name == "docker daemon" && check.Status == "WARN" && strings.Contains(check.Detail, "exit status 1") {
			return
		}
	}
	t.Fatalf("missing stopped Docker daemon warning: %s", out)
}

func TestDoctorExtensionInventory(t *testing.T) {
	hooksDir := t.TempDir()
	cfg, _ := doctorConfig(t, "hooks_dir: "+hooksDir+"\n")
	addr := serveCLI(t, &mockDaemon{status: &agentdv1.GetStatusResponse{}})
	check := func(name, status, detail string) {
		t.Helper()
		out, _, err := execCLI(t, addr, nil, "doctor", "--config", cfg, "--json")
		if err != nil {
			t.Fatal(err)
		}
		for _, got := range parseDoctorOutput(t, out).Checks {
			if got.Name == name && got.Status == status && strings.Contains(got.Detail, detail) {
				return
			}
		}
		t.Fatalf("missing check %q (%s, %q): %s", name, status, detail, out)
	}
	check("workspace inventory", "OK", "docker, ephemeral, git_worktree, local_dir")
	check("lifecycle hooks", "OK", "0 configured")

	manifest := `apiVersion: agentd/v1
kind: HookManifest
metadata:
  id: policy-check
spec:
  executable: policy-check
  hookPoints: [before_start_run]
`
	path := filepath.Join(hooksDir, "policy.yaml")
	if err := os.WriteFile(path, []byte(manifest), 0600); err != nil {
		t.Fatal(err)
	}
	check("lifecycle hooks", "OK", "1 configured (policy-check)")
	if err := os.WriteFile(path, []byte("spec: ["), 0600); err != nil {
		t.Fatal(err)
	}
	check("lifecycle hooks", "WARN", "policy.yaml")
}
