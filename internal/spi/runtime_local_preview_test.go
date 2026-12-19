package spi

import (
	"context"
	"sync"
	"testing"
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

type localPreviewDriver struct {
	id          string
	mu          sync.Mutex
	calls       int
	lastLevel   pb.ProbeLevel
	lastCatalog bool
	fn          func(ctx context.Context, level pb.ProbeLevel) (*pb.RuntimeDescriptor, error)
}

func (d *localPreviewDriver) ID() string                 { return d.id }
func (d *localPreviewDriver) Family() pb.ProtocolFamily  { return pb.ProtocolFamily_PROTOCOL_FAMILY_CODEX }
func (d *localPreviewDriver) Source() string             { return "builtin" }
func (d *localPreviewDriver) OpenSession(context.Context, OpenRequest) (RuntimeSession, error) {
	return nil, nil
}

func (d *localPreviewDriver) Probe(ctx context.Context, level pb.ProbeLevel) (*pb.RuntimeDescriptor, error) {
	d.mu.Lock()
	d.calls++
	d.lastLevel = level
	d.lastCatalog = CatalogOnly(ctx)
	fn := d.fn
	d.mu.Unlock()
	if fn != nil {
		return fn(ctx, level)
	}
	desc := &pb.RuntimeDescriptor{
		RuntimeId:         d.id,
		Installed:         true,
		AuthState:         pb.RuntimeAuthState_RUNTIME_AUTH_STATE_NOT_PROBED,
		ModelCatalogState: pb.ModelCatalogState_MODEL_CATALOG_STATE_NOT_PROBED,
	}
	if level == pb.ProbeLevel_PROBE_LEVEL_LOCAL && CatalogOnly(ctx) {
		desc.Models = []*pb.ModelDescriptor{{Id: "preview-model", DisplayName: "Preview"}}
		desc.ModelCatalogState = pb.ModelCatalogState_MODEL_CATALOG_STATE_PARTIAL
		desc.ModelCatalogIssue = pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_UNSPECIFIED
	}
	return desc, nil
}

func (d *localPreviewDriver) snapshot() (calls int, level pb.ProbeLevel, catalog bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.calls, d.lastLevel, d.lastCatalog
}

func TestLocalCatalogOnlyPreviewAndCacheIsolation(t *testing.T) {
	const (
		local   = pb.ProbeLevel_PROBE_LEVEL_LOCAL
		partial = pb.ModelCatalogState_MODEL_CATALOG_STATE_PARTIAL
		none    = pb.ModelCatalogState_MODEL_CATALOG_STATE_NOT_PROBED
	)
	r := NewRuntimeRegistry()
	d := &localPreviewDriver{id: "fixture"}
	r.MustRegister(d)

	probe := func(catalogOnly bool, maxAge uint32, wantHit bool) *pb.RuntimeDescriptor {
		t.Helper()
		ctx := t.Context()
		if catalogOnly {
			ctx = WithCatalogOnly(ctx)
		}
		rows, err := r.ProbeWithCache(ctx, local, []string{"fixture"}, maxAge, func(_ *pb.RuntimeDescriptor, hit bool) error {
			if hit != wantHit {
				t.Errorf("catalogOnly=%t maxAge=%d hit=%t want=%t", catalogOnly, maxAge, hit, wantHit)
			}
			return nil
		})
		if err != nil || len(rows) != 1 {
			t.Fatalf("probe failed: rows=%d err=%v", len(rows), err)
		}
		return rows[0]
	}

	preview := probe(true, 30, false)
	if preview.GetModelCatalogState() != partial || len(preview.GetModels()) != 1 || preview.GetModels()[0].GetId() != "preview-model" {
		t.Fatalf("unexpected preview: %+v", preview)
	}
	if preview.GetAuthState() != pb.RuntimeAuthState_RUNTIME_AUTH_STATE_NOT_PROBED || preview.GetAuthenticated() {
		t.Fatalf("preview must not claim auth: %+v", preview)
	}

	// Plain LOCAL probe must miss preview cache and omit preview models.
	plain := probe(false, 30, false)
	if plain.GetModelCatalogState() != none || len(plain.GetModels()) != 0 {
		t.Fatalf("plain LOCAL leaked preview: %+v", plain)
	}

	// Both cache entries remain independently hot.
	if got := probe(true, 30, true); got.GetModelCatalogState() != partial || len(got.GetModels()) != 1 {
		t.Fatalf("cached preview lost: %+v", got)
	}
	if got := probe(false, 30, true); got.GetModelCatalogState() != none || len(got.GetModels()) != 0 {
		t.Fatalf("cached plain LOCAL corrupted: %+v", got)
	}

	// Heartbeat and ProbeAll never read the preview cache and never pass catalogOnly.
	hb, err := r.ProbeHeartbeat(t.Context(), local, "fixture")
	if err != nil || hb.GetModelCatalogState() != none || len(hb.GetModels()) != 0 {
		t.Fatalf("ProbeHeartbeat leaked preview: desc=%+v err=%v", hb, err)
	}
	all, err := r.ProbeAll(t.Context(), local, []string{"fixture"})
	if err != nil || len(all) != 1 || all[0].GetModelCatalogState() != none || len(all[0].GetModels()) != 0 {
		t.Fatalf("ProbeAll leaked preview: rows=%+v err=%v", all, err)
	}

	// max_age_seconds=0 forces a fresh read on the preview cache key.
	if got := probe(true, 0, false); got.GetModelCatalogState() != partial || len(got.GetModels()) != 1 {
		t.Fatalf("force refresh failed: %+v", got)
	}

	// Smaller maxAge takes precedence; partialCatalogCacheTTL caps larger maxAge.
	key := probeKey{id: "fixture", level: local, catalogOnly: true}
	r.mu.Lock()
	entry := r.cache[key]
	entry.at = time.Now().Add(-6 * time.Second)
	r.cache[key] = entry
	r.mu.Unlock()
	probe(true, 30, true)
	probe(true, 5, false)

	r.mu.Lock()
	entry = r.cache[key]
	entry.at = time.Now().Add(-(partialCatalogCacheTTL + time.Second))
	r.cache[key] = entry
	r.mu.Unlock()
	probe(true, 30, false)
}

func TestCatalogOnlyDoesNotAffectAccountOrUnspecified(t *testing.T) {
	for _, tc := range []struct {
		name      string
		level     pb.ProbeLevel
		wantLevel pb.ProbeLevel
	}{
		{"account", pb.ProbeLevel_PROBE_LEVEL_ACCOUNT, pb.ProbeLevel_PROBE_LEVEL_ACCOUNT},
		{"unspecified", pb.ProbeLevel_PROBE_LEVEL_UNSPECIFIED, pb.ProbeLevel_PROBE_LEVEL_LOCAL},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := NewRuntimeRegistry()
			d := &localPreviewDriver{id: "fixture"}
			r.MustRegister(d)

			// Seed LOCAL + catalogOnly cache first to ensure neither path reads it.
			_, err := r.ProbeWithCache(WithCatalogOnly(t.Context()), pb.ProbeLevel_PROBE_LEVEL_LOCAL, []string{"fixture"}, 30, nil)
			if err != nil {
				t.Fatal(err)
			}
			rows, err := r.ProbeWithCache(WithCatalogOnly(t.Context()), tc.level, []string{"fixture"}, 30, func(_ *pb.RuntimeDescriptor, hit bool) error {
				if hit {
					t.Errorf("%s unexpectedly hit cache", tc.name)
				}
				return nil
			})
			if err != nil || len(rows) != 1 {
				t.Fatalf("probe %s failed: rows=%d err=%v", tc.name, len(rows), err)
			}
			if rows[0].GetModelCatalogState() != pb.ModelCatalogState_MODEL_CATALOG_STATE_NOT_PROBED || len(rows[0].GetModels()) != 0 {
				t.Fatalf("%s leaked preview: %+v", tc.name, rows[0])
			}
			_, gotLevel, gotCatalog := d.snapshot()
			if gotLevel != tc.wantLevel || gotCatalog {
				t.Fatalf("%s driver saw level=%s catalogOnly=%t, want level=%s catalogOnly=false", tc.name, gotLevel, gotCatalog, tc.wantLevel)
			}
		})
	}
}

func TestLocalCatalogOnlyNormalizesInvalidPreviews(t *testing.T) {
	const (
		local   = pb.ProbeLevel_PROBE_LEVEL_LOCAL
		partial = pb.ModelCatalogState_MODEL_CATALOG_STATE_PARTIAL
		none    = pb.ModelCatalogState_MODEL_CATALOG_STATE_NOT_PROBED
	)
	models := []*pb.ModelDescriptor{{Id: "m1"}}
	for _, tc := range []struct {
		name      string
		desc      *pb.RuntimeDescriptor
		wantState pb.ModelCatalogState
		wantCount int
		wantCache bool
	}{
		{
			name: "available rejected on local",
			desc: &pb.RuntimeDescriptor{
				RuntimeId: "fixture", Installed: true, AuthState: pb.RuntimeAuthState_RUNTIME_AUTH_STATE_NOT_PROBED,
				ModelCatalogState: pb.ModelCatalogState_MODEL_CATALOG_STATE_AVAILABLE, Models: models,
			},
			wantState: none, wantCache: true,
		},
		{
			name: "partial with issue rejected",
			desc: &pb.RuntimeDescriptor{
				RuntimeId: "fixture", Installed: true, AuthState: pb.RuntimeAuthState_RUNTIME_AUTH_STATE_NOT_PROBED,
				ModelCatalogState: partial, ModelCatalogIssue: pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_TRUNCATED, Models: models,
			},
			wantState: none, wantCache: true,
		},
		{
			name: "partial with blank id rejected",
			desc: &pb.RuntimeDescriptor{
				RuntimeId: "fixture", Installed: true, AuthState: pb.RuntimeAuthState_RUNTIME_AUTH_STATE_NOT_PROBED,
				ModelCatalogState: partial, Models: []*pb.ModelDescriptor{{Id: "m1"}, {Id: "  "}},
			},
			wantState: none, wantCache: true,
		},
		{
			name: "partial with empty models rejected",
			desc: &pb.RuntimeDescriptor{
				RuntimeId: "fixture", Installed: true, AuthState: pb.RuntimeAuthState_RUNTIME_AUTH_STATE_NOT_PROBED,
				ModelCatalogState: partial,
			},
			wantState: none, wantCache: true,
		},
		{
			name: "partial while uninstalled rejected",
			desc: &pb.RuntimeDescriptor{
				RuntimeId: "fixture", Installed: false,
				ModelCatalogState: partial, Models: models,
			},
			wantState: none, wantCache: false,
		},
		{
			name: "partial with probe error rejected",
			desc: &pb.RuntimeDescriptor{
				RuntimeId: "fixture", Installed: true, AuthState: pb.RuntimeAuthState_RUNTIME_AUTH_STATE_NOT_PROBED,
				ModelCatalogState: partial, ProbeError: "boom", Models: models,
			},
			wantState: none, wantCache: false,
		},
		{
			name: "unspecified auth normalized to not probed and cached",
			desc: &pb.RuntimeDescriptor{
				RuntimeId: "fixture", Installed: true,
				ModelCatalogState: partial, Models: models,
			},
			wantState: partial, wantCount: 1, wantCache: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := NewRuntimeRegistry()
			r.MustRegister(&localPreviewDriver{
				id: "fixture",
				fn: func(context.Context, pb.ProbeLevel) (*pb.RuntimeDescriptor, error) {
					return tc.desc, nil
				},
			})
			for i := range 2 {
				wantHit := i == 1 && tc.wantCache
				rows, err := r.ProbeWithCache(WithCatalogOnly(t.Context()), local, []string{"fixture"}, 30, func(_ *pb.RuntimeDescriptor, hit bool) error {
					if hit != wantHit {
						t.Errorf("attempt %d hit=%t want=%t", i, hit, wantHit)
					}
					return nil
				})
				if err != nil || len(rows) != 1 {
					t.Fatalf("attempt %d failed: rows=%d err=%v", i, len(rows), err)
				}
				if rows[0].GetModelCatalogState() != tc.wantState || len(rows[0].GetModels()) != tc.wantCount {
					t.Fatalf("attempt %d got state=%s models=%d want state=%s models=%d",
						i, rows[0].GetModelCatalogState(), len(rows[0].GetModels()), tc.wantState, tc.wantCount)
				}
				if rows[0].GetAuthState() != pb.RuntimeAuthState_RUNTIME_AUTH_STATE_NOT_PROBED {
					t.Fatalf("attempt %d got auth=%s want NOT_PROBED", i, rows[0].GetAuthState())
				}
			}
		})
	}
}
