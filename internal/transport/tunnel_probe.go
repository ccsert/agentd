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

const probeFailureDebounceThreshold = 2

type runtimeProbeCache struct {
	registry *spi.RuntimeRegistry
	desired  agentdv1.ProbeLevel
	interval time.Duration

	mu                  sync.Mutex
	wg                  sync.WaitGroup
	runtimes            []*agentdv1.RuntimeDescriptor
	level               agentdv1.ProbeLevel
	lastProbedAt        time.Time
	inFlight            bool
	consecutiveFailures map[string]int
	consecutiveEmptyMod map[string]int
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
	return &runtimeProbeCache{
		registry:            registry,
		desired:             level,
		interval:            cfg.EffectiveHeartbeatProbeInterval(),
		consecutiveFailures: make(map[string]int),
		consecutiveEmptyMod: make(map[string]int),
	}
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
	runtimes, err := c.registry.ProbeAll(ctx, c.desired, nil)
	runtimes = cloneRuntimeSnapshot(runtimes)

	c.mu.Lock()
	defer c.mu.Unlock()
	c.inFlight = false
	if err == nil && ctx.Err() == nil {
		merged := c.mergeWithPreviousLocked(runtimes)
		c.runtimes, c.level, c.lastProbedAt = merged, c.desired, time.Now()
	}
}

// mergeWithPreviousLocked shields heartbeats from single-shot transient CLI probe
// timeouts, loss of authentication evidence, or empty catalogs while surfacing persistent changes.
func (c *runtimeProbeCache) mergeWithPreviousLocked(next []*agentdv1.RuntimeDescriptor) []*agentdv1.RuntimeDescriptor {
	if c.level != c.desired || len(c.runtimes) == 0 {
		for _, desc := range next {
			id := desc.GetRuntimeId()
			if desc.GetAuthState() == agentdv1.RuntimeAuthState_RUNTIME_AUTH_STATE_PROBE_FAILED {
				c.consecutiveFailures[id] = probeFailureDebounceThreshold
			} else {
				delete(c.consecutiveFailures, id)
			}
			delete(c.consecutiveEmptyMod, id)
		}
		return next
	}

	prevByID := make(map[string]*agentdv1.RuntimeDescriptor, len(c.runtimes))
	for _, prev := range c.runtimes {
		prevByID[prev.GetRuntimeId()] = prev
	}

	merged := make([]*agentdv1.RuntimeDescriptor, len(next))
	for i, desc := range next {
		id := desc.GetRuntimeId()
		prev := prevByID[id]
		state := desc.GetAuthState()
		previousState := prev.GetAuthState()
		probeFailed := state == agentdv1.RuntimeAuthState_RUNTIME_AUTH_STATE_PROBE_FAILED
		lostAuthEvidence := desc.GetInstalled() && state == agentdv1.RuntimeAuthState_RUNTIME_AUTH_STATE_UNKNOWN &&
			(previousState == agentdv1.RuntimeAuthState_RUNTIME_AUTH_STATE_AUTHENTICATED ||
				previousState == agentdv1.RuntimeAuthState_RUNTIME_AUTH_STATE_UNAUTHENTICATED)
		if probeFailed {
			delete(c.consecutiveEmptyMod, id)
		}
		if (probeFailed || lostAuthEvidence) && prev.GetInstalled() &&
			previousState != agentdv1.RuntimeAuthState_RUNTIME_AUTH_STATE_PROBE_FAILED {
			c.consecutiveFailures[id]++
			if c.consecutiveFailures[id] < probeFailureDebounceThreshold {
				merged[i] = proto.CloneOf(prev)
				continue
			}
		} else {
			delete(c.consecutiveFailures, id)
		}

		if c.desired == agentdv1.ProbeLevel_PROBE_LEVEL_MODELS &&
			desc.GetInstalled() &&
			!probeFailed &&
			len(desc.GetModels()) == 0 &&
			prev != nil && len(prev.GetModels()) > 0 {
			c.consecutiveEmptyMod[id]++
			if c.consecutiveEmptyMod[id] < probeFailureDebounceThreshold {
				kept := proto.CloneOf(desc)
				kept.Models = cloneModels(prev.GetModels())
				if kept.GetDefaultModel() == "" {
					kept.DefaultModel = prev.GetDefaultModel()
				}
				merged[i] = kept
				continue
			}
		} else {
			delete(c.consecutiveEmptyMod, id)
		}

		merged[i] = desc
	}
	return merged
}

func cloneModels(models []*agentdv1.ModelDescriptor) []*agentdv1.ModelDescriptor {
	if len(models) == 0 {
		return nil
	}
	out := make([]*agentdv1.ModelDescriptor, len(models))
	for i, m := range models {
		out[i] = proto.CloneOf(m)
	}
	return out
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
