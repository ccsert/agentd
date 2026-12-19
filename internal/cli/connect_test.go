package cli

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/credentials"
	"agentd.dev/agentd/internal/store/sqlite"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
	"github.com/zalando/go-keyring"
)

const previousBinding = "# preserve the existing file\ncontrol_plane_endpoint: https://old.example.test\n"

type fakeEnrollControlPlane struct {
	agentdv1connect.UnimplementedControlPlaneServiceHandler
	caps           []string
	enrollCalls    atomic.Int32
	registerCalls  atomic.Int32
	enrollRequests chan *agentdv1.EnrollMachineRequest
	endpoint       string
	dispatch       string
	bundleVersion  string
	beforeRegister func() error
}

func (f *fakeEnrollControlPlane) EnrollMachine(_ context.Context, req *connect.Request[agentdv1.EnrollMachineRequest]) (*connect.Response[agentdv1.EnrollMachineResponse], error) {
	f.enrollCalls.Add(1)
	if f.enrollRequests != nil {
		f.enrollRequests <- req.Msg
	}
	return connect.NewResponse(&agentdv1.EnrollMachineResponse{
		ServerCapabilities:            f.caps,
		MachineId:                     "machine-enrolled-1",
		ControlPlaneToken:             "issued-secret-token-xyz",
		ControlPlaneEndpoint:          f.endpoint,
		RecommendedLocalSyncMode:      agentdv1.LocalSyncMode_LOCAL_SYNC_MODE_FULL_REDACTED,
		RecommendedRemoteDispatchMode: f.dispatch,
		CapabilityBundle:              &agentdv1.CapabilityBundle{BundleVersion: f.bundleVersion},
	}), nil
}

func (f *fakeEnrollControlPlane) RegisterMachine(_ context.Context, req *connect.Request[agentdv1.RegisterMachineRequest]) (*connect.Response[agentdv1.RegisterMachineResponse], error) {
	f.registerCalls.Add(1)
	if req.Header().Get("Authorization") != "Bearer valid-machine-token" {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("invalid machine token"))
	}
	if req.Msg.GetMachine().GetMachineId() == "" || req.Msg.GetMachine().GetProfileName() != "work" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("missing profile identity"))
	}
	if f.beforeRegister != nil {
		if err := f.beforeRegister(); err != nil {
			return nil, connect.NewError(connect.CodeInternal, err)
		}
	}
	return connect.NewResponse(&agentdv1.RegisterMachineResponse{MachineId: "registered-machine", ServerCapabilities: f.caps}), nil
}

func TestHeartbeatOnlyConnect(t *testing.T) {
	for _, syncBundle := range []bool{false, true} {
		t.Run(fmt.Sprintf("bundle=%t", syncBundle), func(t *testing.T) {
			writeBindingProfile(t, "")
			cp := &fakeEnrollControlPlane{caps: []string{"heartbeat_only"}, dispatch: "allow_all", bundleVersion: "v1", enrollRequests: make(chan *agentdv1.EnrollMachineRequest, 1)}
			wantBundle := ""
			if syncBundle {
				cp.caps = append(cp.caps, "sync_capability_bundle")
				wantBundle = "v1"
			}
			srv := serveBindingControlPlane(t, cp)
			report := connectResult(t, srv.URL, "--heartbeat-only", "--enroll-token", "once")
			cfg := loadBindingProfile(t)
			if !(<-cp.enrollRequests).GetMachine().GetHeartbeatOnly() || !report.HeartbeatOnly || !cfg.HeartbeatOnly ||
				cfg.HeartbeatProbeLevel != "local" || cfg.LocalSyncMode != "off" || cfg.RemoteDispatchMode != "disabled" || report.BundleVersion != wantBundle {
				t.Fatalf("unexpected heartbeat binding: %+v", report)
			}
			checkBindingCredential(t, cfg, "issued-secret-token-xyz")
			if _, err := executeBindingCLI("connect", srv.URL, "--machine-token", "valid-machine-token"); err == nil {
				t.Fatal("silently downgraded to full tunnel")
			}
			if _, err := executeBindingCLI("connect", srv.URL+"/other", "--machine-token", "valid-machine-token", "--heartbeat-only"); err == nil {
				t.Fatal("changed endpoint")
			}
			if cp.registerCalls.Load() != 0 {
				t.Fatal("contacted another endpoint or changed mode")
			}
			direct := connectResult(t, srv.URL, "--machine-token", "valid-machine-token", "--heartbeat-only")
			if !direct.HeartbeatOnly || direct.MachineID != "registered-machine" {
				t.Fatal("direct binding lost mode")
			}
			if _, err := executeBindingCLI("disconnect"); err != nil {
				t.Fatal(err)
			}
			if loadBindingProfile(t).HeartbeatOnly {
				t.Fatal("mode survived disconnect")
			}
		})
	}
}

func TestHeartbeatOnlyRejectsUnsafeBinding(t *testing.T) {
	for _, tc := range []struct {
		name, initial string
		args          []string
		wantRPC       int32
	}{
		{"old enrollment", "", []string{"--enroll-token", "once"}, 1},
		{"old verifier", "", []string{"--machine-token", "valid-machine-token"}, 1},
		{"skip verification", "", []string{"--machine-token", "valid-machine-token", "--skip-verify"}, 0},
		{"existing orchestrator", previousBinding, []string{"--enroll-token", "once"}, 0},
		{"dispatch", "", []string{"--enroll-token", "once", "--remote-dispatch", "allow_all"}, 0},
		{"upload", "", []string{"--enroll-token", "once", "--local-sync", "metadata_usage"}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			initial := tc.initial + "log_level: info\n"
			path := writeBindingProfile(t, initial)
			cp := &fakeEnrollControlPlane{}
			srv := serveBindingControlPlane(t, cp)
			_, err := executeBindingCLI(append([]string{"connect", srv.URL, "--heartbeat-only"}, tc.args...)...)
			if err == nil || !strings.Contains(err.Error(), "heartbeat") || cp.enrollCalls.Load()+cp.registerCalls.Load() != tc.wantRPC {
				t.Fatalf("wrong negotiation failure: %v", err)
			}
			checkBindingFile(t, path, initial)
			checkBindingCredential(t, loadBindingProfile(t), "")
		})
	}
}

func TestConnectAndDisconnectCLI(t *testing.T) {
	dataDir := t.TempDir()
	initial := fmt.Sprintf("data_dir: %q\nlog_level: debug\n", dataDir)
	path := writeBindingProfile(t, initial)
	cp := &fakeEnrollControlPlane{
		enrollRequests: make(chan *agentdv1.EnrollMachineRequest, 1),
		endpoint:       "https://canonical.example.test/rpc///",
		dispatch:       "isolated_only",
		bundleVersion:  "bundle-init-1",
	}
	srv := serveBindingControlPlane(t, cp)
	res := connectResult(t, srv.URL+"///", "--enroll-token", "one-time-tok-99",
		"--name", "dev-mac", "--label", "env=dev", "--label", "gpu=apple")
	if !res.EnrolledViaRPC || res.Profile != "work" || res.MachineID != "machine-enrolled-1" ||
		res.BundleVersion != "bundle-init-1" || res.ConfigPath != path {
		t.Fatalf("unexpected connect result: %+v", res)
	}
	select {
	case req := <-cp.enrollRequests:
		if req.GetEnrollmentToken() != "one-time-tok-99" || req.GetDisplayName() != "dev-mac" ||
			req.GetMachine().GetProfileName() != "work" || req.GetMachine().GetLabels()["gpu"] != "apple" {
			t.Fatalf("unexpected EnrollMachine payload: %v", req)
		}
	default:
		t.Fatal("missing EnrollMachine request")
	}
	raw, err := os.ReadFile(path)
	if err != nil || bytes.Contains(raw, []byte("issued-secret-token-xyz")) {
		t.Fatalf("expected config without the credential: read error %v", err)
	}
	cfg := loadBindingProfile(t)
	if cfg.Profile != "work" || cfg.DataDir != dataDir || cfg.LogLevel != "debug" ||
		cfg.ControlPlaneEndpoint != "https://canonical.example.test/rpc" ||
		cfg.EffectiveLocalSyncMode() != config.LocalSyncModeFullRedacted ||
		cfg.EffectiveHeartbeatProbeLevel() != config.HeartbeatProbeLevelModels || res.DaemonRunning || res.DaemonStartCommand == "" {
		t.Fatalf("unexpected reloaded config: %+v", cfg)
	}
	checkBindingCredential(t, cfg, "issued-secret-token-xyz")
	checkMachineState(t, cfg, "machine-enrolled-1", cfg.ControlPlaneEndpoint)
	if output, err := executeBindingCLI("disconnect"); err != nil {
		t.Fatalf("disconnect failed: %v\n%s", err, output)
	}
	checkBindingCredential(t, cfg, "")
	if after := loadBindingProfile(t); after.ControlPlaneEndpoint != "" || after.DataDir != dataDir {
		t.Fatalf("unexpected config after disconnect: %+v", after)
	}
	checkBindingFile(t, filepath.Join(dataDir, "config.yaml"), "")
}

func TestConnectRejectsInvalidLocalInputsBeforeEnrollment(t *testing.T) {
	path := writeBindingProfile(t, previousBinding)
	// An environment override must not hide an invalid CLI value.
	t.Setenv("AGENTD_REMOTE_DISPATCH_MODE", "isolated_only")
	cp := &fakeEnrollControlPlane{endpoint: "https://canonical.example.test/rpc"}
	srv := serveBindingControlPlane(t, cp)
	for _, tc := range []struct {
		name     string
		endpoint string
		flags    []string
		wantErr  string
	}{
		{name: "scheme", endpoint: "file:///tmp/rpc", wantErr: "HTTP(S)"},
		{name: "missing host", endpoint: "https:///rpc", wantErr: "HTTP(S)"},
		{name: "trust tier", flags: []string{"--trust-tier", "unknown"}, wantErr: "trust_tier"},
		{name: "sync mode", flags: []string{"--local-sync", "unknown"}, wantErr: "local_sync_mode"},
		{name: "dispatch mode", flags: []string{"--remote-dispatch", "unknown"}, wantErr: "remote_dispatch_mode"},
		{name: "probe level", flags: []string{"--probe-level", "invalid"}, wantErr: "heartbeat_probe_level"},
		{name: "empty probe level", flags: []string{"--probe-level="}, wantErr: "--probe-level"},
		{name: "label syntax", flags: []string{"--label", "missing-value"}, wantErr: "invalid label"},
		{name: "label content", flags: []string{"--label", "key=\x00"}, wantErr: "labels require"},
		{name: "config path", flags: []string{"--config", filepath.Join(path, "config.yaml")}, wantErr: "config"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			endpoint := tc.endpoint
			if endpoint == "" {
				endpoint = srv.URL
			}
			args := append([]string{"connect", endpoint, "--enroll-token", "one-time-token"}, tc.flags...)
			if _, err := executeBindingCLI(args...); err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("expected %q error, got %v", tc.wantErr, err)
			}
			if cp.enrollCalls.Load() != 0 {
				t.Fatal("invalid options consumed the enrollment token")
			}
			checkBindingFile(t, path, previousBinding)
			checkBindingCredential(t, loadBindingProfile(t), "")
		})
	}
}

func TestConnectKeepsCLIEndpointWhenEnrollmentEndpointIsBlank(t *testing.T) {
	for _, tc := range []struct {
		name     string
		endpoint string
	}{
		{name: "empty"},
		{name: "whitespace only", endpoint: " \t "},
	} {
		t.Run(tc.name, func(t *testing.T) {
			writeBindingProfile(t, previousBinding)
			cp := &fakeEnrollControlPlane{endpoint: tc.endpoint}
			srv := serveBindingControlPlane(t, cp)
			res := connectResult(t, srv.URL+"///", "--enroll-token", "one-time-token")
			if !res.EnrolledViaRPC || res.Endpoint != srv.URL {
				t.Fatalf("expected normalized CLI endpoint %q, got %+v", srv.URL, res)
			}
			cfg := loadBindingProfile(t)
			if cfg.ControlPlaneEndpoint != srv.URL {
				t.Fatalf("expected stored CLI endpoint %q, got %q", srv.URL, cfg.ControlPlaneEndpoint)
			}
			checkBindingCredential(t, cfg, "issued-secret-token-xyz")
			checkMachineState(t, cfg, res.MachineID, srv.URL)
		})
	}
}

func TestConnectRejectsInvalidEnrollmentResponse(t *testing.T) {
	for _, tc := range []struct {
		name     string
		endpoint string
		dispatch string
		wantErr  string
	}{
		{name: "invalid endpoint", endpoint: "https:///rpc", wantErr: "control_plane_endpoint"},
		{name: "invalid scheme endpoint", endpoint: "file:///tmp/rpc", wantErr: "control_plane_endpoint"},
		{name: "invalid dispatch", endpoint: "https://canonical.example.test", dispatch: "unknown", wantErr: "remote_dispatch_mode"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := writeBindingProfile(t, previousBinding)
			cfg := loadBindingProfile(t)
			setBindingCredential(t, cfg, "old-machine-token")
			cp := &fakeEnrollControlPlane{endpoint: tc.endpoint, dispatch: tc.dispatch, bundleVersion: "new-bundle"}
			srv := serveBindingControlPlane(t, cp)
			_, err := executeBindingCLI("connect", srv.URL, "--enroll-token", "one-time-token")
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) || cp.enrollCalls.Load() != 1 {
				t.Fatalf("expected failed enrollment response containing %q, got %v", tc.wantErr, err)
			}
			checkBindingFile(t, path, previousBinding)
			checkBindingCredential(t, cfg, "old-machine-token")
			checkMachineState(t, cfg, "", "")
		})
	}
}

func TestConnectMachineTokenVerification(t *testing.T) {
	for _, tc := range []struct {
		name  string
		token string
		skip  bool
		calls int32
	}{
		{name: "accepted", token: "valid-machine-token", calls: 1},
		{name: "rejected", token: "invalid-machine-token", calls: 1},
		{name: "offline", token: "offline-machine-token", skip: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := writeBindingProfile(t, previousBinding)
			cfg := loadBindingProfile(t)
			setBindingCredential(t, cfg, "old-machine-token")
			cp := &fakeEnrollControlPlane{}
			srv := serveBindingControlPlane(t, cp)
			args := []string{"--machine-token", tc.token, "--trust-tier", "shared_isolated"}
			if tc.skip {
				args = append(args, "--skip-verify")
			}
			if tc.name == "rejected" {
				_, err := executeBindingCLI(append([]string{"connect", srv.URL}, args...)...)
				if connect.CodeOf(err) != connect.CodeUnauthenticated {
					t.Fatalf("expected unauthenticated, got %v", err)
				}
				checkBindingCredential(t, cfg, "old-machine-token")
				checkBindingFile(t, path, previousBinding)
				checkMachineState(t, cfg, "", "")
			} else {
				res := connectResult(t, srv.URL, args...)
				if res.EnrolledViaRPC || res.Endpoint != srv.URL ||
					res.MachineID == "" || (!tc.skip && res.MachineID != "registered-machine") {
					t.Fatalf("unexpected direct connect result: %+v", res)
				}
				checkBindingCredential(t, cfg, tc.token)
				checkMachineState(t, cfg, res.MachineID, srv.URL)
			}
			if got := cp.registerCalls.Load(); got != tc.calls {
				t.Fatalf("RegisterMachine calls = %d, want %d", got, tc.calls)
			}
		})
	}
}

func TestConnectRestoresCredentialWhenConfigPublicationFails(t *testing.T) {
	path := writeBindingProfile(t, previousBinding)
	cfg := loadBindingProfile(t)
	setBindingCredential(t, cfg, "old-machine-token")
	cp := &fakeEnrollControlPlane{beforeRegister: func() error {
		files, err := filepath.Glob(filepath.Join(filepath.Dir(path), ".config-*.yaml"))
		if err != nil {
			return err
		}
		for _, file := range files {
			raw, err := os.ReadFile(file)
			if err != nil {
				return err
			}
			if string(raw) != previousBinding {
				return os.Remove(file)
			}
		}
		return errors.New("missing staged config")
	}}
	srv := serveBindingControlPlane(t, cp)
	_, err := executeBindingCLI("connect", srv.URL, "--machine-token", "valid-machine-token")
	if err == nil || !strings.Contains(err.Error(), "replace config") {
		t.Fatalf("expected config publication failure, got %v", err)
	}
	checkBindingCredential(t, cfg, "old-machine-token")
	checkBindingFile(t, path, previousBinding)
	checkMachineState(t, cfg, "", "")
}

func TestConnectRollsBackAfterStateWriteFailure(t *testing.T) {
	for _, tc := range []struct{ name, original, oldMachine, oldToken string }{
		{name: "existing", original: previousBinding, oldMachine: "old-machine", oldToken: "old-machine-token"},
		{name: "first binding"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := writeBindingProfile(t, tc.original)
			cfg := loadBindingProfile(t)
			st, err := sqlite.Open(t.Context(), cfg.StateDBPath())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = st.Close() })
			if tc.oldMachine != "" {
				setBindingCredential(t, cfg, tc.oldToken)
				if err := st.UpsertMachineState(t.Context(), cfg.Profile, tc.oldMachine, cfg.ControlPlaneEndpoint); err != nil {
					t.Fatal(err)
				}
				if err := st.UpsertCapabilityBundle(t.Context(), cfg.Profile, &agentdv1.CapabilityBundle{BundleVersion: "old-bundle"}, false); err != nil {
					t.Fatal(err)
				}
			}
			db, err := sql.Open("sqlite", cfg.StateDBPath())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = db.Close() })
			if _, err := db.Exec(`CREATE TRIGGER reject_bundle BEFORE INSERT ON capability_bundles
				BEGIN SELECT RAISE(ABORT, 'test blocks bundle writes'); END`); err != nil {
				t.Fatal(err)
			}
			cp := &fakeEnrollControlPlane{endpoint: "https://canonical.example.test", bundleVersion: "new-bundle"}
			srv := serveBindingControlPlane(t, cp)
			_, err = executeBindingCLI("connect", srv.URL, "--enroll-token", "one-time-token")
			if err == nil || !strings.Contains(err.Error(), "test blocks bundle writes") {
				t.Fatalf("expected state write failure, got %v", err)
			}
			checkBindingFile(t, path, tc.original)
			checkBindingCredential(t, cfg, tc.oldToken)
			checkMachineState(t, cfg, tc.oldMachine, cfg.ControlPlaneEndpoint)
			bundle, ok, err := st.GetCapabilityBundle(t.Context(), cfg.Profile)
			if err != nil || ok != (tc.oldMachine != "") || (ok && bundle.GetBundleVersion() != "old-bundle") {
				t.Fatalf("unexpected capability bundle after rollback: %v, %t, %v", bundle, ok, err)
			}
		})
	}
}

func writeBindingProfile(t *testing.T, content string) string {
	t.Helper()
	keyring.MockInitWithError(errors.New("test keyring disabled"))
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	t.Setenv("PATH", t.TempDir())
	t.Setenv("AGENTD_HEARTBEAT_PROBE_LEVEL", "")
	os.Unsetenv("AGENTD_HEARTBEAT_PROBE_LEVEL")
	t.Setenv("AGENTD_LISTEN_ADDR", "127.0.0.1:0")
	t.Setenv("AGENTD_LOCAL_TOKEN", "")
	t.Setenv("AGENTD_RUN_TOKEN", "")
	defaults, err := config.DefaultConfig("work")
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(defaults.DataDir, "config.yaml")
	if content != "" {
		if err := os.MkdirAll(defaults.DataDir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return path
}

func serveBindingControlPlane(t *testing.T, cp *fakeEnrollControlPlane) *httptest.Server {
	t.Helper()
	_, handler := agentdv1connect.NewControlPlaneServiceHandler(cp)
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	return srv
}

func executeBindingCLI(args ...string) ([]byte, error) {
	var out bytes.Buffer
	cmd := NewRootCmd()
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs(append([]string{"--profile", "work", "--json"}, args...))
	err := cmd.Execute()
	return out.Bytes(), err
}

func connectResult(t *testing.T, endpoint string, flags ...string) connectReport {
	t.Helper()
	out, err := executeBindingCLI(append([]string{"connect", endpoint}, flags...)...)
	if err != nil {
		t.Fatalf("connect failed: %v\n%s", err, out)
	}
	var result connectReport
	if err := json.Unmarshal(out, &result); err != nil {
		t.Fatalf("decode connect JSON: %v\n%s", err, out)
	}
	return result
}

func loadBindingProfile(t *testing.T) config.Config {
	t.Helper()
	cfg, err := config.Load("work", "")
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

func setBindingCredential(t *testing.T, cfg config.Config, token string) {
	t.Helper()
	if err := credentials.NewStore(cfg.Profile, cfg.DataDir).Set("control_plane_token", token); err != nil {
		t.Fatal(err)
	}
}

func checkBindingCredential(t *testing.T, cfg config.Config, want string) {
	t.Helper()
	token, err := credentials.NewStore(cfg.Profile, cfg.DataDir).Get("control_plane_token")
	if want == "" && errors.Is(err, credentials.ErrNotFound) {
		return
	}
	if err != nil || token != want {
		t.Fatalf("unexpected stored machine credential: %v", err)
	}
}

func checkBindingFile(t *testing.T, path, want string) {
	t.Helper()
	raw, err := os.ReadFile(path)
	if want == "" && errors.Is(err, os.ErrNotExist) {
		return
	}
	if err != nil || string(raw) != want {
		t.Fatalf("unexpected config at %s: %q, %v", path, raw, err)
	}
}

func checkMachineState(t *testing.T, cfg config.Config, wantID, wantEndpoint string) {
	t.Helper()
	db, err := sql.Open("sqlite", cfg.StateDBPath())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var id, endpoint string
	err = db.QueryRow(`SELECT machine_id, control_plane_endpoint FROM machine_state WHERE profile_name = ?`, cfg.Profile).Scan(&id, &endpoint)
	if wantID == "" && errors.Is(err, sql.ErrNoRows) {
		return
	}
	if err != nil || id != wantID || endpoint != wantEndpoint {
		t.Fatalf("unexpected machine state: %q, %q, %v", id, endpoint, err)
	}
}

func TestConnectRespectsProfileProbeLevel(t *testing.T) {
	path := writeBindingProfile(t, "heartbeat_probe_level: none\n")
	cp := &fakeEnrollControlPlane{enrollRequests: make(chan *agentdv1.EnrollMachineRequest, 2)}
	srv := serveBindingControlPlane(t, cp)

	connectResult(t, srv.URL, "--enroll-token", "fixture")
	if descriptors := (<-cp.enrollRequests).GetMachine().GetRuntimes(); len(descriptors) != 0 {
		t.Fatalf("probe none uploaded runtime descriptors: %v", descriptors)
	}
	if cfg := loadBindingProfile(t); cfg.EffectiveHeartbeatProbeLevel() != config.HeartbeatProbeLevelNone {
		t.Fatalf("existing probe level was replaced: %q", cfg.HeartbeatProbeLevel)
	}
	connectResult(t, srv.URL, "--enroll-token", "fixture", "--probe-level", "account")
	if len((<-cp.enrollRequests).GetMachine().GetRuntimes()) == 0 {
		t.Fatal("explicit account probe returned no runtime descriptors")
	}
	if cfg := loadBindingProfile(t); cfg.EffectiveHeartbeatProbeLevel() != config.HeartbeatProbeLevelAccount {
		t.Fatalf("explicit probe level was not saved to %s: %q", path, cfg.HeartbeatProbeLevel)
	}
}

type connectStatusServer struct {
	agentdv1connect.UnimplementedDaemonServiceHandler
	endpoint string
}

func (s connectStatusServer) GetStatus(context.Context, *connect.Request[agentdv1.GetStatusRequest]) (*connect.Response[agentdv1.GetStatusResponse], error) {
	return connect.NewResponse(&agentdv1.GetStatusResponse{
		Machine:              &agentdv1.MachineDescriptor{ProfileName: "work", MachineId: "machine-enrolled-1"},
		ControlPlaneEndpoint: s.endpoint,
	}), nil
}

func TestConnectReportsRunningDaemonBinding(t *testing.T) {
	for _, tc := range []struct {
		name, endpoint, token string
		wantRestart           bool
	}{
		{"different endpoint", "https://old.example.test", "issued-secret-token-xyz", true},
		{"credential rotated", "https://new.example.test", "old-token", true},
		{"unchanged", "https://new.example.test", "issued-secret-token-xyz", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			writeBindingProfile(t, "heartbeat_probe_level: local\nlocal_auth: false\n")
			path, handler := agentdv1connect.NewDaemonServiceHandler(connectStatusServer{endpoint: tc.endpoint})
			mux := http.NewServeMux()
			mux.Handle(path, handler)
			daemon := httptest.NewServer(mux)
			t.Cleanup(daemon.Close)
			t.Setenv("AGENTD_LISTEN_ADDR", daemon.URL)
			t.Setenv("AGENTD_ENDPOINT", "http://127.0.0.1:1") // Ignore unrelated daemon-client target overrides.
			setBindingCredential(t, loadBindingProfile(t), tc.token)
			cp := &fakeEnrollControlPlane{endpoint: "https://new.example.test"}
			report := connectResult(t, serveBindingControlPlane(t, cp).URL, "--enroll-token", "fixture")
			if !report.DaemonRunning || report.DaemonEndpoint != tc.endpoint ||
				report.DaemonRestartRequired != tc.wantRestart || (report.DaemonStartCommand != "") != tc.wantRestart {
				t.Fatalf("unexpected daemon report: %+v", report)
			}
		})
	}
}

func TestConnectIsolatedMacHome(t *testing.T) {
	if runtime.GOOS != "darwin" {
		t.Skip("macOS login keychain is independent of HOME")
	}
	writeBindingProfile(t, "")
	t.Setenv("AGENTD_DISABLE_KEYRING", "")
	// The mock accepts writes, so falling back after a Keychain call cannot pass.
	keyring.MockInit()
	srv := serveBindingControlPlane(t, &fakeEnrollControlPlane{})
	connectResult(t, srv.URL, "--enroll-token", "once")
	cfg := loadBindingProfile(t)
	p := filepath.Join(cfg.DataDir, "credentials", "control_plane_token.secret")
	info, err := os.Stat(p)
	if err != nil || info.Mode().Perm() != 0600 {
		t.Fatal("temporary HOME used the login keyring for control_plane_token")
	}
	checkBindingCredential(t, cfg, "issued-secret-token-xyz")
	if _, err := executeBindingCLI("disconnect"); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(p); !os.IsNotExist(err) {
		t.Fatal("credential survived disconnect")
	}
}
