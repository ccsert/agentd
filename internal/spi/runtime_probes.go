package spi

import (
	"context"
	"sync"
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
)

type probeKey struct {
	id          string
	level       pb.ProbeLevel
	catalogOnly bool
}

const partialCatalogCacheTTL = 15 * time.Second

type probeEntry struct {
	at     time.Time
	maxAge time.Duration
	desc   *pb.RuntimeDescriptor
}

// Caller holds the registry write lock. In-flight probes from a replaced
// driver must not repopulate its cache.
func (r *RuntimeRegistry) invalidateProbes(id string) {
	r.generation++
	for key := range r.cache {
		if key.id == id {
			delete(r.cache, key)
		}
	}
}

func (r *RuntimeRegistry) remember(key probeKey, generation uint64, desc *pb.RuntimeDescriptor) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if generation != r.generation || key.level < pb.ProbeLevel_PROBE_LEVEL_LOCAL || key.level > pb.ProbeLevel_PROBE_LEVEL_MODELS {
		return
	}
	delete(r.cache, key)
	if !desc.GetInstalled() || desc.GetProbeError() != "" || desc.AuthState == pb.RuntimeAuthState_RUNTIME_AUTH_STATE_PROBE_FAILED || desc.AuthState == pb.RuntimeAuthState_RUNTIME_AUTH_STATE_UNAUTHENTICATED {
		return
	}
	var maxAge time.Duration
	switch {
	case key.level == pb.ProbeLevel_PROBE_LEVEL_MODELS:
		switch desc.ModelCatalogState {
		case pb.ModelCatalogState_MODEL_CATALOG_STATE_AVAILABLE, pb.ModelCatalogState_MODEL_CATALOG_STATE_EMPTY, pb.ModelCatalogState_MODEL_CATALOG_STATE_UNSUPPORTED:
		case pb.ModelCatalogState_MODEL_CATALOG_STATE_PARTIAL:
			if !cacheablePartialCatalog(key, desc) {
				return
			}
			maxAge = partialCatalogCacheTTL
		default:
			return
		}
	case key.level == pb.ProbeLevel_PROBE_LEVEL_LOCAL && key.catalogOnly:
		switch desc.ModelCatalogState {
		case pb.ModelCatalogState_MODEL_CATALOG_STATE_NOT_PROBED:
		case pb.ModelCatalogState_MODEL_CATALOG_STATE_PARTIAL:
			if !cacheablePartialCatalog(key, desc) {
				return
			}
			maxAge = partialCatalogCacheTTL
		default:
			return
		}
	}
	r.cache[key] = probeEntry{at: time.Now(), maxAge: maxAge, desc: proto.CloneOf(desc)}
}

func cacheablePartialCatalog(key probeKey, desc *pb.RuntimeDescriptor) bool {
	if !key.catalogOnly || len(desc.GetModels()) == 0 || desc.GetModelCatalogIssue() != pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_UNSPECIFIED {
		return false
	}
	switch desc.GetAuthState() {
	case pb.RuntimeAuthState_RUNTIME_AUTH_STATE_NOT_PROBED, pb.RuntimeAuthState_RUNTIME_AUTH_STATE_UNKNOWN, pb.RuntimeAuthState_RUNTIME_AUTH_STATE_AUTHENTICATED:
		return true
	default:
		return false
	}
}

// ProbeWithCache always returns rows in request order. When supplied, emit
// receives individual results serially as they become available.
func (r *RuntimeRegistry) ProbeWithCache(ctx context.Context, level pb.ProbeLevel, ids []string, maxAgeSeconds uint32, emit func(*pb.RuntimeDescriptor, bool) error) ([]*pb.RuntimeDescriptor, error) {
	return r.runProbes(ctx, level, ids, runtimeProbeBudget, time.Duration(min(maxAgeSeconds, 60))*time.Second, emit)
}

func (r *RuntimeRegistry) runProbes(ctx context.Context, level pb.ProbeLevel, ids []string, budget, age time.Duration, emit func(*pb.RuntimeDescriptor, bool) error) ([]*pb.RuntimeDescriptor, error) {
	catalogAllowed := level == pb.ProbeLevel_PROBE_LEVEL_LOCAL || level == pb.ProbeLevel_PROBE_LEVEL_MODELS
	if level == pb.ProbeLevel_PROBE_LEVEL_UNSPECIFIED {
		level = pb.ProbeLevel_PROBE_LEVEL_LOCAL
	}
	slots := r.probeSlots
	if level == pb.ProbeLevel_PROBE_LEVEL_LOCAL {
		slots = r.localSlots
	}
	if len(ids) == 0 {
		ids = r.IDs()
	}
	type job struct {
		index  int
		key    probeKey
		driver RuntimeDriver
	}
	var jobs []job
	out := make([]*pb.RuntimeDescriptor, 0, len(ids))
	r.mu.RLock()
	generation := r.generation
	for _, id := range ids {
		d, ok := r.drivers[id]
		if !ok {
			continue
		}
		key := probeKey{id: id, level: level, catalogOnly: catalogAllowed && CatalogOnly(ctx)}
		if entry, ok := r.cache[key]; ok && age > 0 {
			limit := age
			if entry.maxAge > 0 {
				limit = min(limit, entry.maxAge)
			}
			if time.Since(entry.at) < limit {
				out = append(out, proto.CloneOf(entry.desc))
				continue
			}
		}
		jobs = append(jobs, job{len(out), key, d})
		out = append(out, nil)
	}
	r.mu.RUnlock()
	if emit != nil {
		for _, desc := range out {
			if desc != nil {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				if err := emit(desc, true); err != nil {
					return nil, err
				}
			}
		}
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var wg sync.WaitGroup
	var mu sync.Mutex
	var sendErr error
	next := 0
	for range min(len(jobs), cap(slots)) {
		wg.Go(func() {
			for ctx.Err() == nil {
				mu.Lock()
				if next == len(jobs) {
					mu.Unlock()
					return
				}
				item := jobs[next]
				next++
				mu.Unlock()
				select {
				case <-ctx.Done():
					return
				case slots <- struct{}{}:
				}
				if ctx.Err() != nil {
					<-slots
					return
				}
				probeCtx, stop := context.WithTimeout(ctx, budget)
				if !item.key.catalogOnly {
					probeCtx = withoutCatalogOnly(probeCtx)
				}
				desc := probeDriver(probeCtx, item.key.id, item.driver, level)
				if probeCtx.Err() == nil {
					r.remember(item.key, generation, desc)
				}
				stop()
				<-slots
				out[item.index] = desc
				if emit != nil {
					mu.Lock()
					if ctx.Err() == nil {
						if err := emit(desc, false); err != nil {
							sendErr = err
							cancel()
						}
					}
					mu.Unlock()
				}
			}
		})
	}
	wg.Wait()
	if sendErr != nil {
		return nil, sendErr
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

type catalogOnlyKey struct{}

// WithCatalogOnly lets drivers omit ancillary account calls when a local
// client needs just the selectable models. Legacy drivers may ignore it.
func WithCatalogOnly(ctx context.Context) context.Context {
	return context.WithValue(ctx, catalogOnlyKey{}, true)
}

func CatalogOnly(ctx context.Context) bool {
	enabled, _ := ctx.Value(catalogOnlyKey{}).(bool)
	return enabled
}

func withoutCatalogOnly(ctx context.Context) context.Context {
	if !CatalogOnly(ctx) {
		return ctx
	}
	return context.WithValue(ctx, catalogOnlyKey{}, false)
}
