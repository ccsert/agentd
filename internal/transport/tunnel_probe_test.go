package transport

import (
	"testing"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestRuntimeProbeCacheSnapshotDoesNotShareDescriptors(t *testing.T) {
	cache := newRuntimeProbeCache(config.Config{}, spi.NewRuntimeRegistry())
	seed := []*agentdv1.RuntimeDescriptor{{
		RuntimeId: "test-runtime", QuotaWindows: []*agentdv1.RuntimeQuotaWindow{{WindowId: "original"}},
	}}
	cache.seed(seed, agentdv1.ProbeLevel_PROBE_LEVEL_LOCAL)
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

func TestRuntimeProbeCacheDebouncesTransientFailureAndEmptyModels(t *testing.T) {
	cache := newRuntimeProbeCache(config.Config{
		HeartbeatProbeLevel:           config.HeartbeatProbeLevelModels,
		HeartbeatProbeIntervalSeconds: 60,
	}, nil)

	healthy := &agentdv1.RuntimeDescriptor{
		RuntimeId:     "codex",
		Installed:     true,
		Authenticated: true,
		AuthState:     agentdv1.RuntimeAuthState_RUNTIME_AUTH_STATE_AUTHENTICATED,
		AccountLabel:  "dev@example.com",
		DefaultModel:  "gpt-6.2-sol",
		Models: []*agentdv1.ModelDescriptor{
			{Id: "gpt-6.2-sol", DisplayName: "GPT-6.2-Sol", IsDefault: true},
		},
	}
	cache.seed([]*agentdv1.RuntimeDescriptor{healthy}, agentdv1.ProbeLevel_PROBE_LEVEL_MODELS)

	// Single transient probe failure preserves the last healthy snapshot.
	failed := &agentdv1.RuntimeDescriptor{
		RuntimeId:  "codex",
		Installed:  true,
		AuthState:  agentdv1.RuntimeAuthState_RUNTIME_AUTH_STATE_PROBE_FAILED,
		ProbeError: "Codex account/read failed",
	}
	got := cache.mergeWithPreviousLocked([]*agentdv1.RuntimeDescriptor{failed})
	cache.runtimes = got
	if got[0].GetAuthState() != agentdv1.RuntimeAuthState_RUNTIME_AUTH_STATE_AUTHENTICATED || len(got[0].GetModels()) != 1 {
		t.Fatalf("expected single transient failure to keep healthy snapshot, got state=%v models=%d", got[0].GetAuthState(), len(got[0].GetModels()))
	}

	// Second consecutive failure surfaces PROBE_FAILED.
	got = cache.mergeWithPreviousLocked([]*agentdv1.RuntimeDescriptor{failed})
	cache.runtimes = got
	if got[0].GetAuthState() != agentdv1.RuntimeAuthState_RUNTIME_AUTH_STATE_PROBE_FAILED {
		t.Fatalf("expected consecutive failures to surface PROBE_FAILED, got %v", got[0].GetAuthState())
	}

	// Recovery resets failure counter; a single empty model list keeps cached models.
	got = cache.mergeWithPreviousLocked([]*agentdv1.RuntimeDescriptor{healthy})
	cache.runtimes = got
	emptyModels := &agentdv1.RuntimeDescriptor{
		RuntimeId:     "codex",
		Installed:     true,
		Authenticated: true,
		AuthState:     agentdv1.RuntimeAuthState_RUNTIME_AUTH_STATE_AUTHENTICATED,
		AccountLabel:  "dev@example.com",
	}
	got = cache.mergeWithPreviousLocked([]*agentdv1.RuntimeDescriptor{emptyModels})
	cache.runtimes = got
	if len(got[0].GetModels()) != 1 || got[0].GetDefaultModel() != "gpt-6.2-sol" {
		t.Fatalf("expected single empty catalog to retain previous models, got models=%d default=%q", len(got[0].GetModels()), got[0].GetDefaultModel())
	}

	// Second consecutive empty catalog clears cached models.
	got = cache.mergeWithPreviousLocked([]*agentdv1.RuntimeDescriptor{emptyModels})
	if len(got[0].GetModels()) != 0 {
		t.Fatalf("expected consecutive empty catalogs to clear models, got %d", len(got[0].GetModels()))
	}
}

func TestRuntimeProbeCacheDebouncesLostAuthenticationEvidence(t *testing.T) {
	const (
		authenticated   = agentdv1.RuntimeAuthState_RUNTIME_AUTH_STATE_AUTHENTICATED
		unauthenticated = agentdv1.RuntimeAuthState_RUNTIME_AUTH_STATE_UNAUTHENTICATED
		unknown         = agentdv1.RuntimeAuthState_RUNTIME_AUTH_STATE_UNKNOWN
	)
	for _, tc := range []struct {
		name   string
		states []agentdv1.RuntimeAuthState
		want   []agentdv1.RuntimeAuthState
	}{
		{"transient", []agentdv1.RuntimeAuthState{unknown, authenticated, unknown}, []agentdv1.RuntimeAuthState{authenticated, authenticated, authenticated}},
		{"persistent", []agentdv1.RuntimeAuthState{unknown, unknown}, []agentdv1.RuntimeAuthState{authenticated, unknown}},
		{"explicit sign-out", []agentdv1.RuntimeAuthState{unknown, unauthenticated, unknown}, []agentdv1.RuntimeAuthState{authenticated, unauthenticated, unauthenticated}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cache := newRuntimeProbeCache(config.Config{HeartbeatProbeLevel: config.HeartbeatProbeLevelModels}, nil)
			cache.seed([]*agentdv1.RuntimeDescriptor{{RuntimeId: "fixture", Installed: true, AuthState: authenticated,
				Models: []*agentdv1.ModelDescriptor{{Id: "ready-model"}}}}, cache.desired)
			for i, state := range tc.states {
				cache.runtimes = cache.mergeWithPreviousLocked([]*agentdv1.RuntimeDescriptor{{RuntimeId: "fixture",
					Installed: true, AuthState: state, Models: []*agentdv1.ModelDescriptor{{Id: "ready-model"}},
				}})
				if got := cache.runtimes[0]; got.GetAuthState() != tc.want[i] || len(got.GetModels()) != 1 {
					t.Fatalf("probe %d merged to %v, want %v with models", i, got, tc.want[i])
				}
			}
		})
	}
}
