package transport

import (
	"net/http/httptest"
	"testing"

	"agentd.dev/agentd/internal/config"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
)

func TestHeartbeatPolicyMatchesRunningDaemon(t *testing.T) {
	const (
		none    = pb.ProbeLevel_PROBE_LEVEL_UNSPECIFIED
		local   = pb.ProbeLevel_PROBE_LEVEL_LOCAL
		account = pb.ProbeLevel_PROBE_LEVEL_ACCOUNT
		models  = pb.ProbeLevel_PROBE_LEVEL_MODELS
	)
	for _, tc := range []struct {
		name     string
		sequence []string
		want     []pb.ProbeLevel
	}{
		{"disable and re-enable", []string{"models", "none", "models"}, []pb.ProbeLevel{models, none, models}},
		{"default and account", []string{"", " ACCOUNT "}, []pb.ProbeLevel{local, account}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, kernel, _ := hybridFixture(t)
			driver := &reconnectProbeDriver{}
			kernel.Runtimes().MustRegister(driver)
			for i, level := range tc.sequence {
				cfg := config.Config{Profile: "fixture", HeartbeatProbeLevel: level}
				tunnel := NewTunnelClient(cfg, "machine", "", kernel, store, nil)
				server := httptest.NewServer(NewDaemonServer(cfg, "machine", kernel).Handler())
				t.Cleanup(server.Close)

				localRows, err := kernel.Runtimes().ProbeAll(t.Context(), local, nil)
				if err != nil {
					t.Fatal(err)
				}
				reg := &registration{machineID: "machine"}
				tunnel.runtimeProbes.seed(localRows, local)
				before := driver.deepCalls
				// A subsequent configuration change cannot rewrite the running policy.
				cfg.HeartbeatProbeLevel = tc.sequence[(i+1)%len(tc.sequence)]
				for _, opts := range [][]connect.ClientOption{nil, {connect.WithProtoJSON()}} {
					client := agentdv1connect.NewDaemonServiceClient(server.Client(), server.URL, opts...)
					resp, err := client.GetStatus(t.Context(), connect.NewRequest(&pb.GetStatusRequest{SkipRuntimeProbe: true}))
					if err != nil || resp.Msg.HeartbeatProbeLevel == nil || resp.Msg.GetHeartbeatProbeLevel() != tc.want[i] ||
						len(resp.Msg.GetMachine().GetRuntimes()) != 0 {
						t.Fatalf("status for %q: %v %v", level, resp, err)
					}
				}
				if driver.deepCalls != before {
					t.Fatal("status started a model probe")
				}
				for range 2 {
					hb, err := tunnel.heartbeat(t.Context(), reg)
					tunnel.runtimeProbes.wg.Wait()
					if err != nil || (len(hb.GetRuntimes()) == 0) != (tc.want[i] == none) {
						t.Fatalf("heartbeat for %q: %v %v", level, hb, err)
					}
				}
				wantCalls := 0
				if tc.want[i] == models {
					wantCalls = 1
				}
				if driver.deepCalls-before != wantCalls {
					t.Fatalf("level %q started %d deep probes", level, driver.deepCalls-before)
				}
				server.Close()
			}
		})
	}
}
