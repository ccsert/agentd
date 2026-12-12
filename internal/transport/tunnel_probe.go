package transport

import (
	"context"
	"slices"
	"strings"
	"sync"
	"time"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"golang.org/x/sync/errgroup"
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
	inFlight            *heartbeatRefresh
	refreshPending      bool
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

// seed reconciles registration with the live inventory. Never renew the deep
// probe deadline just because the control plane requested another registration.
func (c *runtimeProbeCache) seed(runtimes []*agentdv1.RuntimeDescriptor, level agentdv1.ProbeLevel) []*agentdv1.RuntimeDescriptor {
	return c.seedInventory(runtimes, level, nil)
}

func (c *runtimeProbeCache) seedInventory(runtimes []*agentdv1.RuntimeDescriptor, level agentdv1.ProbeLevel, fresh map[string]*agentdv1.RuntimeDescriptor) []*agentdv1.RuntimeDescriptor {
	if c.desired == agentdv1.ProbeLevel_PROBE_LEVEL_UNSPECIFIED {
		c.mu.Lock()
		c.cancelRefreshLocked()
		c.runtimes, c.level, c.lastProbedAt = nil, c.desired, time.Time{}
		c.mu.Unlock()
		return runtimes
	}
	current := cloneRuntimeSnapshot(runtimes)
	c.mu.Lock()
	c.cancelRefreshLocked()
	now := time.Now()
	c.refreshPending = false
	if level == agentdv1.ProbeLevel_PROBE_LEVEL_LOCAL && c.level == c.desired &&
		c.desired != level && (now.Sub(c.lastProbedAt) < c.interval || len(fresh) > 0) {
		previous := c.byIDLocked()
		if now.Sub(c.lastProbedAt) >= c.interval {
			// Only the new results qualify for this batch.
			previous = nil
			c.lastProbedAt = now
		}
		for i, local := range current {
			id := local.GetRuntimeId()
			cached := previous[id]
			if checked, ok := fresh[id]; ok {
				cached = checked
			}
			if c.canReuseLocked(local, cached, now) {
				current[i] = cached
			} else {
				c.refreshPending = c.refreshPending || local.GetInstalled()
				delete(c.consecutiveFailures, id)
				delete(c.consecutiveEmptyMod, id)
			}
		}
	} else {
		c.level, c.lastProbedAt = level, now
		if len(current) == 0 {
			c.lastProbedAt = time.Time{}
		}
	}
	c.runtimes = current
	c.mu.Unlock()
	return cloneRuntimeSnapshot(current)
}

func (c *runtimeProbeCache) byIDLocked() map[string]*agentdv1.RuntimeDescriptor {
	byID := make(map[string]*agentdv1.RuntimeDescriptor, len(c.runtimes))
	for _, desc := range c.runtimes {
		byID[desc.GetRuntimeId()] = desc
	}
	return byID
}

func (c *runtimeProbeCache) canReuseLocked(local, cached *agentdv1.RuntimeDescriptor, now time.Time) bool {
	return c.matchesLocked(local, cached, now) && now.Sub(cached.GetProbedAt().AsTime()) < c.interval
}

func (c *runtimeProbeCache) matchesLocked(local, cached *agentdv1.RuntimeDescriptor, now time.Time) bool {
	id := local.GetRuntimeId()
	if id == "" || !local.GetInstalled() || !cached.GetInstalled() ||
		local.GetAuthState() != agentdv1.RuntimeAuthState_RUNTIME_AUTH_STATE_NOT_PROBED ||
		local.GetProbeError() != "" || cached.GetProbeError() != "" ||
		local.GetVersion() == "" || local.GetVersion() != cached.GetVersion() ||
		local.GetExecutablePath() == "" || local.GetExecutablePath() != cached.GetExecutablePath() ||
		local.GetSource() != cached.GetSource() || local.GetProtocolFamily() != cached.GetProtocolFamily() {
		return false
	}
	// A debounced failure or empty catalog is not a new successful probe.
	age := now.Sub(cached.GetProbedAt().AsTime())
	if c.consecutiveFailures[id] != 0 || c.consecutiveEmptyMod[id] != 0 ||
		!cached.GetProbedAt().IsValid() || age < 0 {
		return false
	}
	switch cached.GetAuthState() {
	case agentdv1.RuntimeAuthState_RUNTIME_AUTH_STATE_AUTHENTICATED, agentdv1.RuntimeAuthState_RUNTIME_AUTH_STATE_UNKNOWN:
		return c.desired != agentdv1.ProbeLevel_PROBE_LEVEL_MODELS || len(cached.GetModels()) > 0
	default:
		return false
	}
}

func (c *runtimeProbeCache) snapshot(ctx context.Context) []*agentdv1.RuntimeDescriptor {
	if c.desired == agentdv1.ProbeLevel_PROBE_LEVEL_UNSPECIFIED {
		return nil
	}
	c.mu.Lock()
	current := c.runtimes
	stale := c.refreshPending || c.level != c.desired || time.Since(c.lastProbedAt) >= c.interval
	if stale && c.inFlight == nil && ctx.Err() == nil {
		probeCtx, cancel := context.WithCancel(ctx)
		c.inFlight = &heartbeatRefresh{cancel: cancel}
		c.wg.Add(1)
		go c.refresh(probeCtx, c.inFlight)
	}
	c.mu.Unlock()
	// Cached descriptors are immutable. Clone after releasing the lock.
	return cloneRuntimeSnapshot(current)
}

type heartbeatRefresh struct {
	cancel context.CancelFunc
}

func (c *runtimeProbeCache) cancelRefreshLocked() {
	if c.inFlight != nil {
		c.inFlight.cancel()
		c.inFlight = nil
	}
}

// A slow driver must not hold back a completed inventory. Probes still use
// the registry's global slots and the transport's cancellation lifetime.
func (c *runtimeProbeCache) refresh(ctx context.Context, batch *heartbeatRefresh) {
	defer c.wg.Done()
	defer batch.cancel()
	ids := c.registry.IDs()
	var group errgroup.Group
	group.SetLimit(3)
	for _, id := range ids {
		if ctx.Err() != nil {
			break
		}
		group.Go(func() error {
			rows, err := c.registry.ProbeAll(ctx, c.desired, []string{id})
			if err == nil && len(rows) == 1 && rows[0].GetRuntimeId() == id {
				c.publishProbe(ctx, batch, proto.CloneOf(rows[0]))
			}
			return err
		})
	}
	err := group.Wait()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.inFlight != batch {
		return
	}
	c.inFlight = nil
	if ctx.Err() == nil && err == nil {
		c.refreshPending = false
		c.lastProbedAt = time.Now()
		c.level = c.desired
	}
}

func (c *runtimeProbeCache) publishProbe(ctx context.Context, batch *heartbeatRefresh, desc *agentdv1.RuntimeDescriptor) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.inFlight != batch || ctx.Err() != nil {
		return
	}
	// Readers clone immutable snapshots outside the lock. Replace the slice
	// and one descriptor, keeping the rest in registry order.
	updated := slices.Clone(c.runtimes)
	next := c.mergeWithPreviousLocked([]*agentdv1.RuntimeDescriptor{desc})[0]
	i, found := slices.BinarySearchFunc(updated, desc.GetRuntimeId(), func(d *agentdv1.RuntimeDescriptor, id string) int {
		return strings.Compare(d.GetRuntimeId(), id)
	})
	if found {
		updated[i] = next
	} else {
		updated = slices.Insert(updated, i, next)
	}
	c.runtimes = updated
	c.level = c.desired
	// A canceled batch must retry unfinished drivers on the next connection.
	c.refreshPending = true
	c.lastProbedAt = time.Now()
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

	prevByID := c.byIDLocked()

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
