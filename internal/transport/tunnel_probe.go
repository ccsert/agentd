package transport

import (
	"context"
	"sync"
	"time"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
)

const heartbeatProbeTimeout = 15 * time.Second

type runtimeProbeCache struct {
	registry *spi.RuntimeRegistry
	desired  agentdv1.ProbeLevel
	interval time.Duration

	mu           sync.Mutex
	wg           sync.WaitGroup
	runtimes     []*agentdv1.RuntimeDescriptor
	level        agentdv1.ProbeLevel
	lastProbedAt time.Time
	inFlight     bool
}

func newRuntimeProbeCache(cfg config.Config, registry *spi.RuntimeRegistry) *runtimeProbeCache {
	var level agentdv1.ProbeLevel
	switch cfg.EffectiveHeartbeatProbeLevel() {
	case config.HeartbeatProbeLevelLocal:
		level = agentdv1.ProbeLevel_PROBE_LEVEL_LOCAL
	case config.HeartbeatProbeLevelAccount:
		level = agentdv1.ProbeLevel_PROBE_LEVEL_ACCOUNT
	case config.HeartbeatProbeLevelModels:
		level = agentdv1.ProbeLevel_PROBE_LEVEL_MODELS
	}
	return &runtimeProbeCache{registry: registry, desired: level, interval: cfg.EffectiveHeartbeatProbeInterval()}
}

func (t *TunnelClient) runtimeSnapshot(ctx context.Context) []*agentdv1.RuntimeDescriptor {
	return t.runtimeProbes.snapshot(ctx)
}

func (c *runtimeProbeCache) seed(runtimes []*agentdv1.RuntimeDescriptor, level agentdv1.ProbeLevel) {
	if c.desired == agentdv1.ProbeLevel_PROBE_LEVEL_UNSPECIFIED {
		return
	}
	runtimes = cloneRuntimeSnapshot(runtimes)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.runtimes, c.level = runtimes, level
	c.lastProbedAt = time.Time{}
	if len(runtimes) > 0 {
		c.lastProbedAt = time.Now()
	}
}

func (c *runtimeProbeCache) snapshot(ctx context.Context) []*agentdv1.RuntimeDescriptor {
	if c.desired == agentdv1.ProbeLevel_PROBE_LEVEL_UNSPECIFIED {
		return nil
	}
	c.mu.Lock()
	current := c.runtimes
	stale := c.level != c.desired || time.Since(c.lastProbedAt) >= c.interval
	if stale && !c.inFlight && ctx.Err() == nil {
		c.inFlight = true
		c.wg.Add(1)
		go c.refresh(ctx)
	}
	c.mu.Unlock()
	// Cached descriptors are immutable. Clone after releasing the lock.
	return cloneRuntimeSnapshot(current)
}

func (c *runtimeProbeCache) refresh(ctx context.Context) {
	defer c.wg.Done()
	probeCtx, cancel := context.WithTimeout(ctx, heartbeatProbeTimeout)
	defer cancel()
	runtimes, err := c.registry.ProbeAll(probeCtx, c.desired, nil)
	runtimes = cloneRuntimeSnapshot(runtimes)

	c.mu.Lock()
	defer c.mu.Unlock()
	c.inFlight = false
	if err == nil && ctx.Err() == nil {
		c.runtimes, c.level, c.lastProbedAt = runtimes, c.desired, time.Now()
	}
}

func cloneRuntimeSnapshot(runtimes []*agentdv1.RuntimeDescriptor) []*agentdv1.RuntimeDescriptor {
	if len(runtimes) == 0 {
		return nil
	}
	cloned := make([]*agentdv1.RuntimeDescriptor, len(runtimes))
	for i, runtime := range runtimes {
		cloned[i] = proto.CloneOf(runtime)
	}
	return cloned
}
