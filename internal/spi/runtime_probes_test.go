package spi

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestLocalProbeIndependentOfDeepQueue(t *testing.T) {
	r := NewRuntimeRegistry()
	entered, release := make(chan struct{}, 3), make(chan struct{})
	slow := []string{"one", "two", "three"}
	for _, id := range slow {
		r.MustRegister(&barrierProbeDriver{id: id, entered: entered, release: release})
	}
	r.MustRegister(&registryDriver{id: "fast", desc: &pb.RuntimeDescriptor{RuntimeId: "fast", Installed: true}})
	var wg sync.WaitGroup
	defer func() { close(release); wg.Wait() }()
	wg.Go(func() { _, _ = r.ProbeAll(t.Context(), pb.ProbeLevel_PROBE_LEVEL_MODELS, slow) })
	for range slow {
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("deep probes did not start")
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	got, err := r.ProbeAll(ctx, pb.ProbeLevel_PROBE_LEVEL_LOCAL, []string{"fast"})
	if err != nil || len(got) != 1 || !got[0].Installed {
		t.Fatalf("local blocked %v %v", got, err)
	}
}

func TestProbeStreamDeliversBeforeSlowAndCancels(t *testing.T) {
	r := NewRuntimeRegistry()
	r.MustRegister(&barrierProbeDriver{id: "slow", entered: make(chan struct{}, 1), release: make(chan struct{})})
	r.MustRegister(&registryDriver{id: "fast", desc: &pb.RuntimeDescriptor{RuntimeId: "fast", Installed: true}})
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	stop := errors.New("stop")
	_, err := r.ProbeWithCache(ctx, pb.ProbeLevel_PROBE_LEVEL_MODELS, []string{"slow", "fast"}, 10, func(d *pb.RuntimeDescriptor, cached bool) error {
		if d.RuntimeId != "fast" || cached {
			t.Errorf("unexpected first result %v", d)
		}
		return stop
	})
	if !errors.Is(err, stop) || len(r.probeSlots) != 0 {
		t.Fatalf("cancel: %v", err)
	}
}

func TestProbeCacheIsolatedByLevelAndDriver(t *testing.T) {
	r := NewRuntimeRegistry()
	d := &registryDriver{id: "fixture", desc: &pb.RuntimeDescriptor{RuntimeId: "fixture", Installed: true, DisplayName: "original"}}
	r.MustRegister(d)
	probe := func(level pb.ProbeLevel, age uint32, cached bool) *pb.RuntimeDescriptor {
		t.Helper()
		rows, err := r.ProbeWithCache(t.Context(), level, nil, age, func(_ *pb.RuntimeDescriptor, hit bool) error {
			if cached != hit {
				t.Errorf("cache hit %t want %t", hit, cached)
			}
			return nil
		})
		if err != nil || len(rows) != 1 {
			t.Fatalf("probe %v", err)
		}
		return rows[0]
	}
	const local = pb.ProbeLevel_PROBE_LEVEL_LOCAL
	probe(local, 10, false).DisplayName = "mutated"
	if probe(local, 10, true).DisplayName != "original" {
		t.Fatal("cache mutated")
	}
	probe(pb.ProbeLevel_PROBE_LEVEL_MODELS, 10, false)
	probe(local, 0, false)
	if err := r.Upsert(d); err != nil {
		t.Fatal(err)
	}
	d.err = errors.New("broken probe")
	probe(local, 10, false)
	d.err = nil
	probe(local, 10, false)
	probe(local, 10, true)
}

func TestProbeCacheSeparatesCatalogAndDiagnostics(t *testing.T) {
	r := NewRuntimeRegistry()
	d := &registryDriver{id: "fixture", desc: &pb.RuntimeDescriptor{RuntimeId: "fixture", Installed: true, AuthState: pb.RuntimeAuthState_RUNTIME_AUTH_STATE_NOT_PROBED, Models: []*pb.ModelDescriptor{{Id: "a"}}}}
	r.MustRegister(d)
	for i, tc := range []struct{ only, hit bool }{{true, false}, {false, false}, {true, true}, {false, true}} {
		ctx := t.Context()
		if tc.only {
			ctx = WithCatalogOnly(ctx)
		}
		rows, err := r.ProbeWithCache(ctx, pb.ProbeLevel_PROBE_LEVEL_MODELS, nil, 30, func(_ *pb.RuntimeDescriptor, hit bool) error {
			if hit != tc.hit {
				t.Errorf("request %d hit=%t", i, hit)
			}
			return nil
		})
		if err != nil || len(rows) != 1 {
			t.Fatalf("request %d: %v", i, err)
		}
	}
}

func TestProbeCachePartialCatalogOnly(t *testing.T) {
	const (
		modelsLevel = pb.ProbeLevel_PROBE_LEVEL_MODELS
		partial     = pb.ModelCatalogState_MODEL_CATALOG_STATE_PARTIAL
		notProbed   = pb.RuntimeAuthState_RUNTIME_AUTH_STATE_NOT_PROBED
		unknown     = pb.RuntimeAuthState_RUNTIME_AUTH_STATE_UNKNOWN
		ready       = pb.RuntimeAuthState_RUNTIME_AUTH_STATE_AUTHENTICATED
		unauth      = pb.RuntimeAuthState_RUNTIME_AUTH_STATE_UNAUTHENTICATED
		probeFailed = pb.RuntimeAuthState_RUNTIME_AUTH_STATE_PROBE_FAILED
		unspecified = pb.RuntimeAuthState_RUNTIME_AUTH_STATE_UNSPECIFIED
	)
	models := []*pb.ModelDescriptor{{Id: `["fixture","m1"]`}}
	probe := func(t *testing.T, r *RuntimeRegistry, catalogOnly bool, maxAge uint32, wantHit bool) {
		t.Helper()
		ctx := t.Context()
		if catalogOnly {
			ctx = WithCatalogOnly(ctx)
		}
		rows, err := r.ProbeWithCache(ctx, modelsLevel, nil, maxAge, func(_ *pb.RuntimeDescriptor, hit bool) error {
			if hit != wantHit {
				t.Errorf("cache hit=%t want=%t (catalogOnly=%t maxAge=%d)", hit, wantHit, catalogOnly, maxAge)
			}
			return nil
		})
		if err != nil || len(rows) != 1 {
			t.Fatalf("probe failed: rows=%d err=%v", len(rows), err)
		}
	}

	t.Run("caches trusted partial catalogOnly and honors TTL and forceRefresh", func(t *testing.T) {
		for _, auth := range []pb.RuntimeAuthState{notProbed, unknown, ready} {
			r := NewRuntimeRegistry()
			d := &registryDriver{id: "dsh", desc: &pb.RuntimeDescriptor{
				RuntimeId: "dsh", Installed: true, AuthState: auth,
				ModelCatalogState: partial, Models: models,
			}}
			r.MustRegister(d)
			key := probeKey{id: "dsh", level: modelsLevel, catalogOnly: true}

			probe(t, r, true, 30, false)
			probe(t, r, true, 30, true)

			// Upstream maxAge smaller than partialCatalogCacheTTL must take precedence.
			r.mu.Lock()
			entry := r.cache[key]
			entry.at = time.Now().Add(-6 * time.Second)
			r.cache[key] = entry
			r.mu.Unlock()
			probe(t, r, true, 30, true)
			probe(t, r, true, 5, false)

			// Short partialCatalogCacheTTL caps larger upstream maxAge.
			r.mu.Lock()
			entry = r.cache[key]
			entry.at = time.Now().Add(-(partialCatalogCacheTTL + time.Second))
			r.cache[key] = entry
			r.mu.Unlock()
			probe(t, r, true, 30, false)

			// Fresh entry is bypassed by forceRefresh (maxAge=0), and failure evicts it.
			probe(t, r, true, 30, true)
			d.err = errors.New("dump failed")
			probe(t, r, true, 0, false)
			d.err = nil
			probe(t, r, true, 30, false)
		}
	})

	t.Run("rejects non-catalogOnly and untrusted partial results", func(t *testing.T) {
		for _, tc := range []struct {
			name        string
			catalogOnly bool
			desc        *pb.RuntimeDescriptor
		}{
			{"non-catalogOnly partial", false, &pb.RuntimeDescriptor{RuntimeId: "dsh", Installed: true, AuthState: ready, ModelCatalogState: partial, Models: models}},
			{"with catalog issue", true, &pb.RuntimeDescriptor{RuntimeId: "dsh", Installed: true, AuthState: notProbed, ModelCatalogState: partial, ModelCatalogIssue: pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_REQUEST_FAILED, Models: models}},
			{"with timeout issue", true, &pb.RuntimeDescriptor{RuntimeId: "dsh", Installed: true, AuthState: notProbed, ModelCatalogState: partial, ModelCatalogIssue: pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_TIMEOUT, Models: models}},
			{"empty models", true, &pb.RuntimeDescriptor{RuntimeId: "dsh", Installed: true, AuthState: notProbed, ModelCatalogState: partial}},
			{"probe error", true, &pb.RuntimeDescriptor{RuntimeId: "dsh", Installed: true, AuthState: notProbed, ModelCatalogState: partial, ProbeError: "boom", Models: models}},
			{"unauthenticated", true, &pb.RuntimeDescriptor{RuntimeId: "dsh", Installed: true, AuthState: unauth, ModelCatalogState: partial, Models: models}},
			{"auth probe failed", true, &pb.RuntimeDescriptor{RuntimeId: "dsh", Installed: true, AuthState: probeFailed, ModelCatalogState: partial, Models: models}},
			{"unspecified auth", true, &pb.RuntimeDescriptor{RuntimeId: "dsh", Installed: true, AuthState: unspecified, ModelCatalogState: partial, Models: models}},
			{"not installed", true, &pb.RuntimeDescriptor{RuntimeId: "dsh", Installed: false, AuthState: notProbed, ModelCatalogState: partial, Models: models}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				r := NewRuntimeRegistry()
				r.MustRegister(&registryDriver{id: "dsh", desc: tc.desc})
				probe(t, r, tc.catalogOnly, 30, false)
				probe(t, r, tc.catalogOnly, 30, false)
			})
		}
	})
}
