package transport

import (
	"context"
	"testing"
	"time"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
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

type reconnectProbeDriver struct {
	compactTestDriver
	deepCalls int
}

func (d *reconnectProbeDriver) Probe(_ context.Context, level agentdv1.ProbeLevel) (*agentdv1.RuntimeDescriptor, error) {
	desc := &agentdv1.RuntimeDescriptor{RuntimeId: d.ID(), Installed: true, Version: "1", ExecutablePath: "/bin/test-runtime"}
	if level == agentdv1.ProbeLevel_PROBE_LEVEL_MODELS {
		d.deepCalls++
		desc.AuthState = agentdv1.RuntimeAuthState_RUNTIME_AUTH_STATE_UNKNOWN
		desc.DefaultModel = "selected"
		desc.Models = []*agentdv1.ModelDescriptor{{Id: "selected", ReasoningEfforts: []string{"high"}}}
	}
	return desc, nil
}

type registrationRecorder struct {
	agentdv1connect.ControlPlaneServiceClient
	runtimes []*agentdv1.RuntimeDescriptor
}

func (r *registrationRecorder) RegisterMachine(_ context.Context, req *connect.Request[agentdv1.RegisterMachineRequest]) (*connect.Response[agentdv1.RegisterMachineResponse], error) {
	r.runtimes = req.Msg.GetMachine().GetRuntimes()
	return connect.NewResponse(&agentdv1.RegisterMachineResponse{}), nil
}

func TestTunnelReRegistrationKeepsWarmRuntimeSnapshot(t *testing.T) {
	store, kernel, _ := hybridFixture(t)
	driver := &reconnectProbeDriver{}
	kernel.Runtimes().MustRegister(driver)
	tunnel := NewTunnelClient(config.Config{HeartbeatProbeLevel: config.HeartbeatProbeLevelModels}, "machine", "", kernel, store, nil)
	recorder := &registrationRecorder{}
	tunnel.unary = recorder
	register := func() *registration {
		t.Helper()
		reg, err := tunnel.register(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		return reg
	}
	heartbeat := func(reg *registration) *agentdv1.RuntimeDescriptor {
		t.Helper()
		hb, err := tunnel.heartbeat(t.Context(), reg)
		tunnel.runtimeProbes.wg.Wait()
		if err != nil || len(hb.GetRuntimes()) != 1 {
			t.Fatalf("heartbeat = %v, %v", hb, err)
		}
		return hb.Runtimes[0]
	}

	reg := register()
	if len(recorder.runtimes) != 1 || len(recorder.runtimes[0].Models) != 0 || driver.deepCalls != 0 {
		t.Fatalf("cold registration ran a deep probe: %v", recorder.runtimes)
	}
	heartbeat(reg) // Triggers the first background probe.
	warm := heartbeat(reg)
	if len(warm.Models) != 1 {
		t.Fatalf("missing background result: %v", warm)
	}
	last := tunnel.runtimeProbes.lastProbedAt
	for range 2 {
		reg = register()
		if len(recorder.runtimes) != 1 || !proto.Equal(recorder.runtimes[0], warm) {
			t.Fatalf("registration lost warm snapshot: %v", recorder.runtimes)
		}
		recorder.runtimes[0].Models[0].ReasoningEfforts[0] = "mutated"
		got := heartbeat(reg)
		if !proto.Equal(got, warm) || driver.deepCalls != 1 || !last.Equal(tunnel.runtimeProbes.lastProbedAt) {
			t.Fatalf("first heartbeat changed snapshot or refresh deadline: %v, probes=%d", got, driver.deepCalls)
		}
		got.Models[0].Id = "mutated"
	}
}

func TestRuntimeProbeCacheReRegistrationInvalidation(t *testing.T) {
	const localLevel = agentdv1.ProbeLevel_PROBE_LEVEL_LOCAL
	for _, name := range []string{
		"expired batch", "expired driver", "uninstalled", "removed", "version", "path",
		"sign-out", "failed", "local sign-out", "local failure", "debounced failure", "debounced empty",
		"account downgrade", "local downgrade", "disabled",
	} {
		t.Run(name, func(t *testing.T) {
			cache := newRuntimeProbeCache(config.Config{HeartbeatProbeLevel: config.HeartbeatProbeLevelModels}, nil)
			local := &agentdv1.RuntimeDescriptor{RuntimeId: "fixture", Installed: true, Version: "1", ExecutablePath: "/bin/fixture",
				AuthState: agentdv1.RuntimeAuthState_RUNTIME_AUTH_STATE_NOT_PROBED, ProbedAt: timestamppb.Now()}
			warm := proto.CloneOf(local)
			warm.AuthState = agentdv1.RuntimeAuthState_RUNTIME_AUTH_STATE_AUTHENTICATED
			warm.Authenticated, warm.AccountLabel = true, "account"
			warm.Models = []*agentdv1.ModelDescriptor{{Id: "model"}}
			cache.seed([]*agentdv1.RuntimeDescriptor{warm}, cache.desired)
			switch name {
			case "expired batch":
				cache.lastProbedAt = time.Now().Add(-cache.interval)
			case "expired driver":
				cache.runtimes[0].ProbedAt = timestamppb.New(time.Now().Add(-cache.interval))
			case "uninstalled":
				local.Installed = false
			case "removed":
				local.RuntimeId = "replacement"
			case "version":
				local.Version = "2"
			case "path":
				local.ExecutablePath += "-other"
			case "sign-out":
				cache.runtimes[0].AuthState = agentdv1.RuntimeAuthState_RUNTIME_AUTH_STATE_UNAUTHENTICATED
			case "failed":
				cache.runtimes[0].AuthState = agentdv1.RuntimeAuthState_RUNTIME_AUTH_STATE_PROBE_FAILED
			case "local sign-out":
				local.AuthState = agentdv1.RuntimeAuthState_RUNTIME_AUTH_STATE_UNAUTHENTICATED
			case "local failure":
				local.ProbeError = "version probe failed"
			case "debounced failure":
				cache.consecutiveFailures[local.RuntimeId] = 1
			case "debounced empty":
				cache.consecutiveEmptyMod[local.RuntimeId] = 1
			case "account downgrade":
				cache.desired = agentdv1.ProbeLevel_PROBE_LEVEL_ACCOUNT
			case "local downgrade":
				cache.desired = localLevel
			case "disabled":
				cache.desired = agentdv1.ProbeLevel_PROBE_LEVEL_UNSPECIFIED
			}
			got := cache.seed([]*agentdv1.RuntimeDescriptor{local}, localLevel)
			if len(got) != 1 || !proto.Equal(got[0], local) {
				t.Fatalf("unexpected registration: %v", got)
			}
			ctx, cancel := context.WithCancel(t.Context())
			cancel() // Inspect the next heartbeat without starting another probe.
			hb := cache.snapshot(ctx)
			if name == "disabled" {
				if hb != nil {
					t.Fatalf("unexpected disabled heartbeat: %v", hb)
				}
			} else if len(hb) != 1 || !proto.Equal(hb[0], local) {
				t.Fatalf("unexpected heartbeat: %v", hb)
			}
		})
	}
}

type expiredInventoryDriver struct {
	reconnectProbeDriver
	refuse bool
}

func (d *expiredInventoryDriver) Probe(ctx context.Context, level agentdv1.ProbeLevel) (*agentdv1.RuntimeDescriptor, error) {
	r, err := d.reconnectProbeDriver.Probe(ctx, level)
	if level == agentdv1.ProbeLevel_PROBE_LEVEL_MODELS {
		if d.refuse {
			r.AuthState = agentdv1.RuntimeAuthState_RUNTIME_AUTH_STATE_UNAUTHENTICATED
		}
		r.Models[0].Id = "fresh"
	}
	return r, err
}

func TestTunnelExpiredModelInventory(t *testing.T) {
	for _, kind := range []string{"expired driver", "expired batch", "lease", "sign-out", "different version", "cancelled"} {
		t.Run(kind, func(t *testing.T) {
			store, kernel, _ := hybridFixture(t)
			driver := &expiredInventoryDriver{}
			kernel.Runtimes().MustRegister(driver)
			tunnel := NewTunnelClient(config.Config{HeartbeatProbeLevel: config.HeartbeatProbeLevelModels, HeartbeatProbeIntervalSeconds: 30}, "machine", "", kernel, store, nil)
			recorder := &registrationRecorder{}
			tunnel.unary = recorder
			local, err := kernel.Runtimes().ProbeAll(t.Context(), agentdv1.ProbeLevel_PROBE_LEVEL_LOCAL, nil)
			if err != nil || len(local) != 1 {
				t.Fatalf("local inventory: %v", err)
			}
			old := proto.CloneOf(local[0])
			old.ModelCatalogState = agentdv1.ModelCatalogState_MODEL_CATALOG_STATE_AVAILABLE
			old.Models = []*agentdv1.ModelDescriptor{{Id: "stale"}}
			old.AuthState = agentdv1.RuntimeAuthState_RUNTIME_AUTH_STATE_UNKNOWN
			old.ProbedAt = timestamppb.New(time.Now().Add(-32 * time.Second))
			if kind == "expired batch" {
				old.ProbedAt = timestamppb.Now()
			}
			if kind == "different version" {
				old.Version = "previous"
			}
			cache := tunnel.runtimeProbes
			cache.seed([]*agentdv1.RuntimeDescriptor{old}, cache.desired)
			if kind == "expired batch" {
				cache.lastProbedAt = time.Now().Add(-31 * time.Second)
			}
			if kind == "lease" {
				tunnel.leases.Store("active", &agentdv1.LeaseRef{})
			}
			if kind == "sign-out" {
				driver.refuse = true
			}
			if kind == "cancelled" {
				ctx, cancel := context.WithCancel(t.Context())
				cancel()
				got := tunnel.registrationInventory(ctx, local)
				if len(got) != 1 || len(got[0].Models) != 0 || driver.deepCalls != 0 {
					t.Fatal("cancelled probe ran or used expired catalog")
				}
				return
			}
			if _, err := tunnel.register(t.Context()); err != nil {
				t.Fatal(err)
			}
			want := kind == "expired batch" || kind == "expired driver"
			calls := 0
			if want || kind == "sign-out" {
				calls = 1
			}
			if driver.deepCalls != calls {
				t.Fatalf("deep calls = %d, want %d", driver.deepCalls, calls)
			}
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			for _, row := range []*agentdv1.RuntimeDescriptor{recorder.runtimes[0], cache.snapshot(ctx)[0]} {
				if want {
					if len(row.Models) != 1 || row.Models[0].Id != "fresh" || !row.ProbedAt.AsTime().After(old.ProbedAt.AsTime()) {
						t.Fatalf("missing new probe: %v", row)
					}
				} else if len(row.Models) != 0 || row.Authenticated {
					t.Fatalf("reused invalid models: %v", row)
				}
			}
		})
	}
}

type inventoryBarrierDriver struct {
	compactTestDriver
	id      string
	entered chan struct{}
	release chan struct{}
}

func (d *inventoryBarrierDriver) ID() string { return d.id }
func (d *inventoryBarrierDriver) Probe(ctx context.Context, level agentdv1.ProbeLevel) (*agentdv1.RuntimeDescriptor, error) {
	r := &agentdv1.RuntimeDescriptor{RuntimeId: d.ID(), Installed: true, ExecutablePath: "/bin/" + d.ID(), Version: "1"}
	if level == agentdv1.ProbeLevel_PROBE_LEVEL_MODELS {
		if d.entered != nil {
			close(d.entered)
			// A driver that is still cleaning up after cancellation.
			select {
			case <-d.release:
			case <-time.After(5 * time.Second):
				return nil, context.DeadlineExceeded
			}
		}
		r.AuthState = agentdv1.RuntimeAuthState_RUNTIME_AUTH_STATE_UNKNOWN
		r.Models = []*agentdv1.ModelDescriptor{{Id: d.ID() + "-model"}}
	}
	return r, nil
}

func TestHeartbeatIndependentModelSnapshots(t *testing.T) {
	for _, reconnect := range []bool{false, true} {
		name := "finish"
		if reconnect {
			name = "re-register"
		}
		t.Run(name, func(t *testing.T) {
			store, kernel, _ := hybridFixture(t)
			fast := &inventoryBarrierDriver{id: "fast-fixture"}
			slow := &inventoryBarrierDriver{id: "slow-fixture", entered: make(chan struct{}), release: make(chan struct{})}
			for _, d := range []*inventoryBarrierDriver{slow, fast} {
				kernel.Runtimes().MustRegister(d)
			}
			client := NewTunnelClient(config.Config{HeartbeatProbeLevel: config.HeartbeatProbeLevelModels}, "machine", "", kernel, store, nil)
			recorder := &registrationRecorder{}
			client.unary = recorder
			c := client.runtimeProbes
			t.Cleanup(func() {
				select {
				case <-slow.release:
				default:
					close(slow.release)
				}
				c.wg.Wait()
			})
			if _, err := client.register(t.Context()); err != nil {
				t.Fatal(err)
			}
			first := c.snapshot(t.Context())
			if len(first) != 2 || len(first[0].Models) != 0 {
				t.Fatal("expected only the local inventory")
			}
			select {
			case <-slow.entered:
			case <-time.After(2 * time.Second):
				t.Fatal("slow probe never started")
			}
			deadline := time.Now().Add(2 * time.Second)
			for {
				rows := c.snapshot(t.Context())
				if len(rows) == 2 && rows[0].GetRuntimeId() == fast.ID() && len(rows[0].Models) == 1 && len(rows[1].Models) == 0 {
					rows[0].Models[0].Id = "mutated"
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("fast catalog stalled behind pending driver")
				}
				time.Sleep(time.Millisecond)
			}
			if reconnect {
				if _, err := client.register(t.Context()); err != nil {
					t.Fatal(err)
				}
				if rows := recorder.runtimes; len(rows) != 2 || len(rows[0].Models) != 1 || rows[0].Models[0].Id != "fast-fixture-model" || len(rows[1].Models) != 0 {
					t.Fatalf("registration lost an independently completed driver: %v", rows)
				}
			}
			close(slow.release)
			c.wg.Wait()
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			rows := c.snapshot(ctx)
			if len(rows) != 2 || len(rows[0].Models) != 1 || rows[0].Models[0].Id != "fast-fixture-model" || (len(rows[1].Models) > 0) == reconnect {
				t.Fatalf("snapshot not fenced by registration: %v", rows)
			}
		})
	}
}
