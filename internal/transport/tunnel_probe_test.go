package transport

import (
	"testing"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestRuntimeProbeCacheSnapshotDoesNotShareDescriptors(t *testing.T) {
	cache := newRuntimeProbeCache(config.Config{}, spi.NewRuntimeRegistry())
	seed := []*pb.RuntimeDescriptor{{
		RuntimeId: "test-runtime", QuotaWindows: []*pb.RuntimeQuotaWindow{{WindowId: "original"}},
	}}
	cache.seed(seed, pb.ProbeLevel_PROBE_LEVEL_LOCAL)
	seed[0].QuotaWindows[0].WindowId = "changed seed"

	snapshot := cache.snapshot(t.Context())
	if len(snapshot) != 1 || snapshot[0].QuotaWindows[0].WindowId != "original" {
		t.Fatalf("seed descriptor shared with cache: %v", snapshot)
	}
	snapshot[0].QuotaWindows[0].WindowId = "changed snapshot"
	snapshot[0] = nil
	if got := cache.snapshot(t.Context()); len(got) != 1 || got[0].GetQuotaWindows()[0].WindowId != "original" {
		t.Fatalf("heartbeat descriptor shared with cache: %v", got)
	}
}
