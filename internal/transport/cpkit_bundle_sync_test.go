package transport_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"agentd.dev/agentd/sdk/go/cpkit"
	"google.golang.org/protobuf/proto"
)

func TestControlPlaneKitCapabilityBundleSync(t *testing.T) {
	kit, err := cpkit.New(cpkit.Config{Authorize: func(_ context.Context, machine, header string) bool {
		return machine == "configured-machine" && header == "Bearer test-token"
	}})
	if err != nil {
		t.Fatal(err)
	}
	want := &pb.CapabilityBundle{
		BundleVersion: "bundle-wave9-v1",
		Skills: []*pb.SkillSpec{
			{
				Name:        "triage-skill",
				Description: "Analyze failing checks",
				Content:     "Inspect logs before editing.",
				Version:     "1.0.0",
			},
		},
		InstructionLayers: []*pb.InstructionLayer{
			{
				Id:       "org-baseline",
				Scope:    "org",
				Priority: 10,
				Content:  "Keep diffs minimal and focused.",
				Locked:   true,
			},
		},
	}
	if err := kit.SetBundle("", want); err != nil {
		t.Fatal(err)
	}

	var heartbeats, syncs atomic.Int32
	_, handler := kit.Handler()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case agentdv1connect.ControlPlaneServiceHeartbeatProcedure:
			heartbeats.Add(1)
		case agentdv1connect.ControlPlaneServiceSyncCapabilityBundleProcedure:
			syncs.Add(1)
		}
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)

	tunnel, kernel, _, _ := tunnelFixture(t, server.URL)
	runTunnel(t, tunnel)

	// Confirm the daemon synced the bundle via SyncCapabilityBundle and applied it to the kernel.
	eventually(t, "kernel capability bundle applied", func() bool {
		return kernel.CapabilityBundleVersion() == want.GetBundleVersion()
	})
	active := kernel.ActiveCapabilityBundle()
	if active == nil {
		t.Fatal("kernel ActiveCapabilityBundle returned nil")
	}
	if len(active.GetSkills()) != 1 || !proto.Equal(active.GetSkills()[0], want.GetSkills()[0]) {
		t.Fatalf("synced skills = %+v, want %+v", active.GetSkills(), want.GetSkills())
	}
	if len(active.GetInstructionLayers()) != 1 || !proto.Equal(active.GetInstructionLayers()[0], want.GetInstructionLayers()[0]) {
		t.Fatalf("synced instruction layers = %+v, want %+v", active.GetInstructionLayers(), want.GetInstructionLayers())
	}

	// Confirm subsequent heartbeat reports the applied BundleVersion back to cpkit.
	eventually(t, "cpkit machine bundle version updated", func() bool {
		m, ok := kit.Machine("configured-machine")
		return ok && m.BundleVersion == want.GetBundleVersion()
	})
	if got := kit.Bundle("configured-machine"); !proto.Equal(got, want) {
		t.Fatalf("kit.Bundle = %+v, want %+v", got, want)
	}

	// Confirm both Heartbeat and SyncCapabilityBundle RPCs executed.
	if heartbeats.Load() < 1 || syncs.Load() < 1 {
		t.Fatalf("expected heartbeat and sync RPCs, got heartbeats=%d syncs=%d", heartbeats.Load(), syncs.Load())
	}

	// Confirm the heartbeat timestamp is populated and online.
	m, ok := kit.Machine("configured-machine")
	if !ok || !m.Online(time.Now(), 30*time.Second) {
		t.Fatalf("expected machine online with synced bundle, got ok=%t machine=%+v", ok, m)
	}
}
