package transport

import (
	"context"
	"sync"
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"
)

// Reconnecting can outlast an individual driver's catalog even when the
// entire probe batch completed recently. Never extend that driver's TTL.
func (c *runtimeProbeCache) expiredModels(local []*pb.RuntimeDescriptor) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	// Registration supersedes the old transport. Keep completed drivers
	// available for the usual per-driver freshness checks.
	c.cancelRefreshLocked()
	if c.desired != pb.ProbeLevel_PROBE_LEVEL_MODELS || c.level != c.desired {
		return nil
	}
	now := time.Now()
	prev := c.byIDLocked()
	var ids []string
	for _, driver := range local {
		id := driver.GetRuntimeId()
		cached := prev[id]
		if c.matchesLocked(driver, cached, now) &&
			(now.Sub(c.lastProbedAt) >= c.interval || now.Sub(cached.GetProbedAt().AsTime()) >= c.interval) {
			ids = append(ids, id)
		}
	}
	return ids
}

func (t *TunnelClient) registrationInventory(ctx context.Context, local []*pb.RuntimeDescriptor) []*pb.RuntimeDescriptor {
	const level = pb.ProbeLevel_PROBE_LEVEL_LOCAL
	c := t.runtimeProbes
	ids := c.expiredModels(local)
	if len(ids) == 0 || t.kernel.ActiveRunCount() != 0 {
		return c.seed(local, level)
	}
	leased := false
	t.leases.Range(func(_, _ any) bool { leased = true; return false })
	if leased {
		return c.seed(local, level)
	}
	// Each driver can finish independently of a slower peer. Use the same
	// shared probe slots as heartbeat and CLI requests, with one total budget.
	check, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	var wg errgroup.Group
	wg.SetLimit(3)
	var mu sync.Mutex
	fresh := make(map[string]*pb.RuntimeDescriptor)
	for _, id := range ids {
		if check.Err() != nil {
			break
		}
		wg.Go(func() error {
			rows, err := c.registry.ProbeAll(check, pb.ProbeLevel_PROBE_LEVEL_MODELS, []string{id})
			if err == nil && len(rows) == 1 && rows[0].GetRuntimeId() == id {
				mu.Lock()
				fresh[id] = proto.CloneOf(rows[0])
				mu.Unlock()
			}
			return nil
		})
	}
	_ = wg.Wait()
	return c.seedInventory(local, level, fresh)
}
