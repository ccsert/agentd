package cli

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
)

const probeBindingEndpoint = "https://probe.example.test"

func setupProbeBinding(t *testing.T, level string, daemon agentdv1connect.DaemonServiceHandler) string {
	t.Helper()
	t.Setenv("AGENTD_DATA_DIR", t.TempDir())
	writeBindingProfile(t, "local_auth: false\nlocal_sync_mode: full_redacted\ncontrol_plane_endpoint: "+probeBindingEndpoint+"\nheartbeat_probe_level: "+level+"\n")
	_, handler := agentdv1connect.NewDaemonServiceHandler(daemon)
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	t.Setenv("AGENTD_ENDPOINT", "")
	t.Setenv("AGENTD_LISTEN_ADDR", server.URL)
	setBindingCredential(t, loadBindingProfile(t), "issued-secret-token-xyz")
	return serveBindingControlPlane(t, &fakeEnrollControlPlane{endpoint: probeBindingEndpoint}).URL
}

func TestConnectLegacyDaemonProbeLevelChange(t *testing.T) {
	for _, tc := range []struct {
		from, to string
		restart  bool
	}{
		{"models", "none", true},
		{"none", "models", true},
		{"models", " MODELS ", false},
		{"none", "none", false},
	} {
		t.Run(tc.from+"-"+tc.to, func(t *testing.T) {
			endpoint := setupProbeBinding(t, tc.from, connectStatusServer{endpoint: probeBindingEndpoint})
			report := connectResult(t, endpoint, "--enroll-token", "fixture", "--probe-level", tc.to)
			if !report.DaemonRunning || report.DaemonEndpoint != report.Endpoint || report.MachineID != "machine-enrolled-1" ||
				report.HeartbeatProbeLevel != strings.ToLower(strings.TrimSpace(tc.to)) || report.DaemonHeartbeatProbeLevel != "" ||
				report.DaemonRestartRequired != tc.restart || (report.DaemonStartCommand != "") != tc.restart {
				t.Fatalf("unexpected restart advice: %+v", report)
			}
		})
	}
}

type liveProbeStatusServer struct {
	connectStatusServer
	level *pb.ProbeLevel
	check func(bool)
}

func (s liveProbeStatusServer) GetStatus(ctx context.Context, req *connect.Request[pb.GetStatusRequest]) (*connect.Response[pb.GetStatusResponse], error) {
	if s.check != nil {
		s.check(req.Msg.GetSkipRuntimeProbe())
	}
	resp, err := s.connectStatusServer.GetStatus(ctx, req)
	resp.Msg.HeartbeatProbeLevel = s.level
	return resp, err
}

func TestConnectReportsLiveHeartbeatProbeLevel(t *testing.T) {
	const (
		none   = pb.ProbeLevel_PROBE_LEVEL_UNSPECIFIED
		models = pb.ProbeLevel_PROBE_LEVEL_MODELS
	)
	for _, tc := range []struct {
		name, from, requested, env string
		live                       pb.ProbeLevel
		wantProfile, wantDaemon    string
		restart                    bool
	}{
		{"disable", "models", "none", "", models, "none", "models", true},
		{"enable", "none", "models", "", none, "models", "none", true},
		{"already disabled", "models", "none", "", none, "none", "none", false},
		{"already enabled", "none", " MODELS ", "", models, "models", "models", false},
		{"unchanged flag omitted", "models", "", "", none, "models", "none", true},
		{"environment wins", "models", "none", "account", pb.ProbeLevel_PROBE_LEVEL_ACCOUNT, "account", "account", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			endpoint := setupProbeBinding(t, tc.from, liveProbeStatusServer{
				connectStatusServer: connectStatusServer{endpoint: probeBindingEndpoint},
				level:               tc.live.Enum(), check: func(skip bool) {
					if !skip {
						t.Error("reading the heartbeat policy triggered a runtime scan")
					}
				},
			})
			if tc.env != "" {
				t.Setenv("AGENTD_HEARTBEAT_PROBE_LEVEL", tc.env)
			}
			var flags []string
			if tc.requested != "" {
				flags = []string{"--probe-level", tc.requested}
			}
			// Rebinding the same machine offline cannot make a running daemon reload.
			for _, report := range []connectReport{
				connectResult(t, endpoint, append([]string{"--enroll-token", "fixture"}, flags...)...),
				connectResult(t, probeBindingEndpoint, append([]string{"--machine-token", "issued-secret-token-xyz", "--skip-verify"}, flags...)...),
			} {
				if !report.DaemonRunning || report.MachineID != "machine-enrolled-1" || report.DaemonEndpoint != report.Endpoint ||
					report.HeartbeatProbeLevel != tc.wantProfile ||
					report.DaemonHeartbeatProbeLevel != tc.wantDaemon || report.DaemonRestartRequired != tc.restart ||
					(report.DaemonStartCommand != "") != tc.restart {
					t.Fatalf("unexpected heartbeat report: %+v", report)
				}
			}
			if tc.env != "" {
				if err := os.Unsetenv("AGENTD_HEARTBEAT_PROBE_LEVEL"); err != nil {
					t.Fatal(err)
				}
				if cfg := loadBindingProfile(t); cfg.EffectiveHeartbeatProbeLevel() != tc.requested {
					t.Fatalf("environment replaced the persisted probe level: %q", cfg.EffectiveHeartbeatProbeLevel())
				}
			}
			if tc.name == "disable" {
				for _, want := range []struct{ lang, profile, daemon, warning string }{
					{"zh", "配置档心跳探测级别", "当前守护进程心跳探测级别", "需要重启守护进程"},
					{"en", "Profile heartbeat probe", "Running heartbeat probe", "RESTART REQUIRED"},
				} {
					out, _, err := invokeUI(t, nil, "--profile", "work", "--lang", want.lang, "connect", endpoint, "--enroll-token", "fixture")
					if err != nil || !strings.Contains(out, want.profile) || !strings.Contains(out, want.daemon) ||
						!strings.Contains(out, want.warning) || !strings.Contains(out, "agentd daemon run --profile 'work'") {
						t.Fatalf("restart advice: %q, %v", out, err)
					}
				}
			}
		})
	}
}

func TestHeartbeatProbeLevelStatusCommands(t *testing.T) {
	for _, tc := range []struct {
		name  string
		level *pb.ProbeLevel
		want  string
	}{
		{"legacy", nil, ""},
		{"disabled", pb.ProbeLevel_PROBE_LEVEL_UNSPECIFIED.Enum(), "none"},
		{"local", pb.ProbeLevel_PROBE_LEVEL_LOCAL.Enum(), "local"},
		{"models", pb.ProbeLevel_PROBE_LEVEL_MODELS.Enum(), "models"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setupProbeBinding(t, "account", liveProbeStatusServer{connectStatusServer: connectStatusServer{endpoint: probeBindingEndpoint}, level: tc.level})
			for _, daemon := range []bool{false, true} {
				args := []string{"--profile", "probe-status-fixture", "--token", "fixture", "--lang", "en"}
				wantJSON := tc.want
				if daemon {
					args = append(args, "daemon")
				} else if tc.level != nil {
					wantJSON = tc.level.String() // status --json retains the protobuf enum.
				}
				args = append(args, "status")
				out, _, err := invokeUI(t, nil, args...)
				if err != nil || strings.Contains(out, "Heartbeat probe level") != (tc.want != "") ||
					(tc.want != "" && !strings.Contains(out, tc.want)) {
					t.Fatalf("%v: %s, %v", args, out, err)
				}
				out, _, err = invokeUI(t, nil, append(args, "--json")...)
				var fields map[string]json.RawMessage
				if err != nil || json.Unmarshal([]byte(out), &fields) != nil {
					t.Fatalf("status JSON: %s, %v", out, err)
				}
				raw, present := fields["heartbeat_probe_level"]
				if present != (tc.level != nil) || (present && string(raw) != `"`+wantJSON+`"`) {
					t.Fatalf("unexpected heartbeat level in %v JSON: %s", args, out)
				}
			}
		})
	}
}
