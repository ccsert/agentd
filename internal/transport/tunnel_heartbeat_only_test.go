package transport_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/transport"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
)

type inventoryPlane struct {
	agentdv1connect.UnimplementedControlPlaneServiceHandler
	t                                  *testing.T
	registrations, heartbeats, bundles atomic.Int32
}

func (p *inventoryPlane) RegisterMachine(_ context.Context, req *connect.Request[pb.RegisterMachineRequest]) (*connect.Response[pb.RegisterMachineResponse], error) {
	n := p.registrations.Add(1)
	m := req.Msg.GetMachine()
	if !m.GetHeartbeatOnly() || len(m.GetRuntimes()) != 1 || (n > 1 && m.GetMachineId() != "bound") {
		p.t.Errorf("wrong registration %d: %v", n, m)
	}
	caps := []string{"heartbeat_only"}
	switch n {
	case 2: // Lost capability on re-registration: no ID update, no fallback.
		return connect.NewResponse(&pb.RegisterMachineResponse{MachineId: "wrong", ServerCapabilities: []string{"poll_only"}}), nil
	case 4:
		caps = append(caps, "sync_capability_bundle")
	}
	return connect.NewResponse(&pb.RegisterMachineResponse{MachineId: "bound", ServerCapabilities: caps, HeartbeatIntervalSeconds: 1}), nil
}

func (p *inventoryPlane) Heartbeat(_ context.Context, req *connect.Request[pb.HeartbeatRequest]) (*connect.Response[pb.HeartbeatResponse], error) {
	if req.Msg.GetMachineId() != "bound" || len(req.Msg.GetHeldRunIds()) != 0 || len(req.Msg.GetRuntimes()) != 1 || p.registrations.Load() == 2 {
		p.t.Errorf("unexpected heartbeat: %v", req.Msg)
	}
	n := p.heartbeats.Add(1)
	if n == 3 {
		return nil, connect.NewError(connect.CodeUnavailable, errors.New("connection interrupted"))
	}
	return connect.NewResponse(&pb.HeartbeatResponse{CapabilityBundleVersion: "v1", ReRegisterRequired: n == 2}), nil
}

func (p *inventoryPlane) SyncCapabilityBundle(_ context.Context, req *connect.Request[pb.SyncCapabilityBundleRequest]) (*connect.Response[pb.SyncCapabilityBundleResponse], error) {
	if p.registrations.Load() != 4 || req.Msg.GetMachineId() != "bound" {
		p.t.Error("bundle fetch without consent")
	}
	p.bundles.Add(1)
	return connect.NewResponse(&pb.SyncCapabilityBundleResponse{Changed: true, Bundle: &pb.CapabilityBundle{BundleVersion: "v1"}}), nil
}

func TestHeartbeatOnlyRejectsMissingCredential(t *testing.T) {
	cfg := config.Config{HeartbeatOnly: true, Profile: "inventory", ControlPlaneEndpoint: "http://127.0.0.1:0", RemoteDispatchMode: "disabled"}
	_, kernel, store, _ := tunnelFixtureWithConfig(t, cfg)
	client := transport.NewTunnelClient(cfg, "machine", "", kernel, store, nil)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := client.RunLoop(ctx); err == nil || ctx.Err() != nil {
		t.Fatal("missing credential accepted")
	}
}

func TestHeartbeatOnlyNegotiatesEveryRegistration(t *testing.T) {
	plane := &inventoryPlane{t: t}
	_, handler := agentdv1connect.NewControlPlaneServiceHandler(plane)
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-token" {
			t.Error("missing machine authentication")
		}
		switch r.URL.Path {
		case agentdv1connect.ControlPlaneServiceRegisterMachineProcedure, agentdv1connect.ControlPlaneServiceHeartbeatProcedure, agentdv1connect.ControlPlaneServiceSyncCapabilityBundleProcedure:
		default:
			t.Errorf("unexpected RPC: %s", r.URL.Path)
		}
		handler.ServeHTTP(w, r)
	}))
	srv.Config.Protocols = &http.Protocols{}
	srv.Config.Protocols.SetHTTP1(true)
	srv.Config.Protocols.SetUnencryptedHTTP2(true)
	srv.Start()
	t.Cleanup(srv.Close)
	tunnel, kernel, _, _ := tunnelFixtureWithConfig(t, config.Config{Profile: "inventory", ControlPlaneEndpoint: srv.URL, HeartbeatOnly: true, MaxConcurrentRuns: 2, RemoteDispatchMode: "disabled", HeartbeatProbeLevel: "local"})
	stop := runTunnel(t, tunnel)
	eventually(t, "re-negotiated heartbeat and bundle", func() bool { return plane.heartbeats.Load() >= 4 && kernel.CapabilityBundleVersion() == "v1" })
	stop()
	if plane.registrations.Load() != 4 || plane.bundles.Load() == 0 {
		t.Fatal("unexpected registration or bundle count")
	}
}
