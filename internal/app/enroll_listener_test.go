package app

import (
	"context"
	"errors"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/store/sqlite"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
	"github.com/zalando/go-keyring"
)

func isolateListenerProfiles(t *testing.T) {
	t.Helper()
	keyring.MockInit()
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	t.Setenv("PATH", t.TempDir())
	for _, key := range []string{"AGENTD_PROFILE", "AGENTD_DATA_DIR", "AGENTD_LISTEN_ADDR", "AGENTD_CONTROL_PLANE_ENDPOINT"} {
		t.Setenv(key, "")
		if err := os.Unsetenv(key); err != nil {
			t.Fatal(err)
		}
	}
}

func TestConnectProfileListenerSelection(t *testing.T) {
	const tcp = "127.0.0.1:17420"
	const custom = "127.0.0.1:27001"
	for _, tc := range []struct {
		name, profile, existing, listen string
	}{
		{"new named", "work", "", "auto"},
		{"new default", "default", "", tcp},
		{"empty config", "work", "empty", tcp},
		{"legacy config", "work", "legacy", tcp},
		{"explicit address", "work", "explicit", custom},
		{"known machine", "work", "identity", tcp},
		{"local token", "work", "token", tcp},
		{"socket marker", "work", "socket", tcp},
		{"existing daemon", "work", "lock", tcp},
		{"environment override", "work", "environment", "auto"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			isolateListenerProfiles(t)
			cfg, err := config.DefaultConfig(tc.profile)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.MkdirAll(cfg.DataDir, 0o700); err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(cfg.DataDir, "config.yaml")
			switch tc.existing {
			case "empty", "legacy", "explicit":
				data := map[string]string{"legacy": "log_level: debug\n", "explicit": "listen_addr: " + custom + "\n"}
				if err := os.WriteFile(path, []byte(data[tc.existing]), 0o600); err != nil {
					t.Fatal(err)
				}
			case "identity":
				st, err := sqlite.Open(t.Context(), cfg.StateDBPath())
				if err != nil {
					t.Fatal(err)
				}
				if err := errors.Join(st.UpsertMachineState(t.Context(), cfg.Profile, "kept", ""), st.Close()); err != nil {
					t.Fatal(err)
				}
			case "token":
				if err := os.WriteFile(cfg.LocalTokenPath(), []byte("fixture"), 0o600); err != nil {
					t.Fatal(err)
				}
			case "socket":
				if err := os.WriteFile(cfg.SocketPath(), nil, 0o600); err != nil {
					t.Fatal(err)
				}
			case "lock":
				lock, err := acquireProfileLock(cfg)
				if err != nil {
					t.Fatal(err)
				}
				defer lock.Close()
			case "environment":
				t.Setenv("AGENTD_LISTEN_ADDR", custom)
			}
			current, err := config.Load(tc.profile, "")
			if err != nil || current.DataDir != cfg.DataDir {
				t.Fatalf("load isolated profile: %v", err)
			}
			res, err := ConnectProfile(t.Context(), current, ConnectOptions{Endpoint: "https://cp.example.test", MachineToken: "fixture", SkipVerify: true})
			if err != nil || res.ConfigPath != path {
				t.Fatalf("connect %q: %v", tc.profile, err)
			}
			if tc.existing == "identity" && res.MachineID != "kept" {
				t.Fatal("replaced existing identity")
			}
			if tc.existing == "environment" {
				if saved, err := config.Load(tc.profile, ""); err != nil || saved.ListenAddr != custom {
					t.Fatalf("environment override lost: %q, %v", saved.ListenAddr, err)
				}
				if err := os.Unsetenv("AGENTD_LISTEN_ADDR"); err != nil {
					t.Fatal(err)
				}
			}
			saved, err := config.Load(tc.profile, "")
			if err != nil || saved.ListenAddr != tc.listen {
				t.Fatalf("persisted listener = %q, %v; want %q", saved.ListenAddr, err, tc.listen)
			}
			if data, err := os.ReadFile(path); err != nil || (strings.Contains(string(data), "listen_addr:") != (tc.listen != tcp)) {
				t.Fatalf("unexpected listener field: %q, %v", data, err)
			}
		})
	}
}

func TestConnectRejectsInvalidBindingBeforeOpeningState(t *testing.T) {
	isolateListenerProfiles(t)
	cfg, err := config.DefaultConfig("fresh")
	if err != nil {
		t.Fatal(err)
	}
	_, err = ConnectProfile(t.Context(), cfg, ConnectOptions{Endpoint: "https://cp.example.test", MachineToken: "fixture", SkipVerify: true, ProbeLevel: "invalid"})
	if err == nil || !strings.Contains(err.Error(), "heartbeat_probe_level") {
		t.Fatalf("invalid probe level: %v", err)
	}
	if _, err := os.Stat(cfg.StateDBPath()); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("invalid options created state: %v", err)
	}
}

type listenerEnrollment struct {
	agentdv1connect.UnimplementedControlPlaneServiceHandler
}

func (listenerEnrollment) EnrollMachine(context.Context, *connect.Request[pb.EnrollMachineRequest]) (*connect.Response[pb.EnrollMachineResponse], error) {
	return connect.NewResponse(&pb.EnrollMachineResponse{ControlPlaneToken: "issued", ControlPlaneEndpoint: "https://canonical.example.test/rpc/"}), nil
}

func TestConnectNamedProfilesCanonicalAndRetry(t *testing.T) {
	isolateListenerProfiles(t)
	_, handler := agentdv1connect.NewControlPlaneServiceHandler(listenerEnrollment{})
	srv := httptest.NewServer(handler)
	defer srv.Close()
	var previous string
	for _, name := range []string{"first", "second"} {
		cfg, err := config.DefaultConfig(name)
		if err != nil {
			t.Fatal(err)
		}
		// Failed token verification opens the DB but does not bind an identity.
		if _, err := ConnectProfile(t.Context(), cfg, ConnectOptions{Endpoint: srv.URL, MachineToken: "invalid"}); err == nil {
			t.Fatal("unexpected verification success")
		}
		if _, err := os.Stat(filepath.Join(cfg.DataDir, "config.yaml")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("published failed binding: %v", err)
		}
		res, err := ConnectProfile(t.Context(), cfg, ConnectOptions{Endpoint: srv.URL, EnrollToken: "fixture", ProbeLevel: config.HeartbeatProbeLevelNone})
		if err != nil {
			t.Fatal(err)
		}
		saved, err := config.Load(name, res.ConfigPath)
		if err != nil || saved.ListenAddr != "auto" || saved.ControlPlaneEndpoint != "https://canonical.example.test/rpc" || saved.DefaultLocalSocketAddr() == previous {
			t.Fatalf("after retry %s: listener %q, endpoint %q, %v", name, saved.ListenAddr, saved.ControlPlaneEndpoint, err)
		}
		previous = saved.DefaultLocalSocketAddr()
	}
}
