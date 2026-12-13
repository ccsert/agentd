package transport

import (
	"context"
	"fmt"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/store/sqlite"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
)

// Pause first after admission and again after the lease has been persisted.
// A single remote run may appear in all three places during startup.
type occupancyWorkspace struct {
	preparing, prepared chan struct{}
}

func (*occupancyWorkspace) Name() string           { return "occupancy" }
func (*occupancyWorkspace) Mode() pb.WorkspaceMode { return pb.WorkspaceMode_WORKSPACE_MODE_LOCAL_DIR }
func (w *occupancyWorkspace) Prepare(ctx context.Context, _ string, spec *pb.WorkspaceSpec) (spi.PreparedWorkspace, error) {
	close(w.preparing)
	select {
	case <-ctx.Done():
		return spi.PreparedWorkspace{}, ctx.Err()
	case <-w.prepared:
		return spi.PreparedWorkspace{Path: spec.GetLocalPath()}, nil
	}
}

type occupancyStore struct {
	spi.Store
	persisted, proceed chan struct{}
}

func (s *occupancyStore) UpsertRunHybridMeta(ctx context.Context, meta spi.RunHybridMeta) error {
	close(s.persisted)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-s.proceed:
		return s.Store.UpsertRunHybridMeta(ctx, meta)
	}
}

type occupancyClient struct {
	agentdv1connect.ControlPlaneServiceClient
	claim *pb.ClaimRunsRequest
}

func (c *occupancyClient) ClaimRuns(_ context.Context, req *connect.Request[pb.ClaimRunsRequest]) (*connect.Response[pb.ClaimRunsResponse], error) {
	c.claim = req.Msg
	return connect.NewResponse(&pb.ClaimRunsResponse{}), nil
}

func TestTunnelStartupOccupancy(t *testing.T) {
	for _, kind := range []string{"local", "remote"} {
		t.Run(kind, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			db, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "state.db"))
			if err != nil {
				cancel()
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = db.Close() })
			store := &occupancyStore{db, make(chan struct{}), make(chan struct{})}
			workspace := &occupancyWorkspace{make(chan struct{}), make(chan struct{})}
			workspaces := spi.NewWorkspaceRegistry(workspace.Mode())
			workspaces.MustRegister(workspace)
			driver := sessionRPCTestDriver{opened: make(chan *pb.RunSpec, 1)}
			runtimes := spi.NewRuntimeRegistry()
			runtimes.MustRegister(driver)
			k := core.NewKernel(runtimes, workspaces, store, nil)
			var workers sync.WaitGroup
			defer func() {
				cancel()
				workers.Wait()
				drain, stop := context.WithTimeout(context.Background(), 3*time.Second)
				defer stop()
				if err := k.Shutdown(drain); err != nil {
					t.Error(err)
				}
			}()

			cfg := config.Config{MaxConcurrentRuns: 1, RemoteDispatchMode: config.RemoteDispatchModeAllowAll,
				HeartbeatProbeLevel: config.HeartbeatProbeLevelNone}
			if kind == "remote" {
				cfg.MaxConcurrentRuns = 2 // An extra slot makes double counting observable.
			}
			k.SetHybridPolicy(core.HybridPolicy{MaxConcurrentRuns: cfg.MaxConcurrentRuns,
				MaxRemoteConcurrentRuns: cfg.EffectiveMaxRemoteConcurrentRuns(), RemoteDispatchMode: cfg.RemoteDispatchMode})
			client := &occupancyClient{}
			pool := &claimPool{starts: make(map[string]*claimStart), queue: make(chan *claimStart, 1)}
			reg := &registration{claims: pool, client: client, machineID: "test", leaseTTL: time.Minute}
			tunnel := NewTunnelClient(cfg, reg.machineID, "", k, store, nil)
			daemon := NewDaemonServer(cfg, reg.machineID, k)
			spec := &pb.RunSpec{RunId: kind, RuntimeId: driver.ID(),
				Workspace: &pb.WorkspaceSpec{Mode: workspace.Mode(), LocalPath: t.TempDir()}}
			await := func(ch <-chan struct{}) {
				t.Helper()
				select {
				case <-ch:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			check := func(stage string, kernelCount, total, available int32, held ...string) {
				t.Helper()
				status, err := daemon.GetStatus(ctx, connect.NewRequest(&pb.GetStatusRequest{SkipRuntimeProbe: true}))
				if err != nil {
					t.Fatal(err)
				}
				if got := status.Msg.GetActiveRunCount(); got != kernelCount {
					t.Errorf("%s: local status count %d; want %d", stage, got, kernelCount)
				}
				hb, err := tunnel.heartbeat(ctx, reg)
				if err != nil || hb.GetActiveRunCount() != total || !slices.Equal(hb.GetHeldRunIds(), held) {
					t.Errorf("%s: heartbeat %v, %v; want count %d, held %q", stage, hb, err, total, held)
				}
				if err := tunnel.claimRuns(ctx, reg); err != nil || client.claim.GetMaxClaims() != available ||
					!slices.Equal(client.claim.GetHeldRunIds(), held) {
					t.Errorf("%s: claim %v, %v; want available %d, held %q", stage, client.claim, err, available, held)
				}
			}
			if kind == "local" {
				start, stop := context.WithCancel(ctx)
				defer stop()
				workers.Go(func() { _, _ = k.StartRun(start, spec, 0) })
				await(workspace.preparing)
				check("preparing", 1, 1, 0)
				stop()
				workers.Wait()
				check("cancelled", 0, 0, 1)
				return
			}

			claim := &pb.ClaimedRun{Spec: spec, Lease: &pb.LeaseRef{RunId: kind, LeaseEpoch: 1}}
			if err := tunnel.enqueueClaim(ctx, reg, pool, claim); err != nil {
				t.Fatal(err)
			}
			check("queued", 0, 1, 1, kind)
			var job *claimStart
			select {
			case job = <-pool.queue:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			workers.Go(func() { tunnel.startClaim(ctx, reg, pool, job) })
			await(workspace.preparing)
			check("preparing", 1, 1, 1, kind)
			close(workspace.prepared)
			await(store.persisted)
			check("persisted", 1, 1, 1, kind)
			close(store.proceed)
			await(job.done)
			check("running", 1, 1, 1, kind)
			if err := k.FenceRun(ctx, kind, 1); err != nil {
				t.Fatal(err)
			}
			check("released", 0, 0, 2)
		})
	}
}

func TestTunnelHeldRunsBeyondDefaultPage(t *testing.T) {
	store, k, _ := hybridFixture(t)
	ctx := t.Context()
	cfg := config.Config{MaxConcurrentRuns: 300, MaxRemoteConcurrentRuns: 261, HeartbeatProbeLevel: config.HeartbeatProbeLevelNone}
	k.SetHybridPolicy(core.HybridPolicy{MaxConcurrentRuns: cfg.MaxConcurrentRuns, MaxRemoteConcurrentRuns: cfg.MaxRemoteConcurrentRuns})
	var want []string
	for _, row := range []spi.RunRecord{
		{RunID: "finished", LeaseEpoch: 1, State: pb.RunState_RUN_STATE_SUCCEEDED},
		{RunID: "cancelled", LeaseEpoch: 1, State: pb.RunState_RUN_STATE_CANCELLED},
		{RunID: "local", State: pb.RunState_RUN_STATE_RUNNING},
	} {
		row.SessionID, row.StreamID, row.RuntimeID = row.RunID, row.RunID, "test"
		if err := store.UpsertRun(ctx, row); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 258 {
		id := fmt.Sprintf("run-%03d", i)
		if err := store.UpsertRun(ctx, spi.RunRecord{RunID: id, SessionID: id, RuntimeID: "test", StreamID: id,
			StartedAt: time.Unix(1000, 0), LeaseEpoch: 1, State: pb.RunState_RUN_STATE_RUNNING}); err != nil {
			t.Fatal(err)
		}
		want = append(want, id)
	}
	if held, err := k.HeldRunIDs(ctx); err != nil || !slices.Equal(held, want) {
		t.Errorf("kernel reported %d leases, want %d: %v", len(held), len(want), err)
	}
	client := &occupancyClient{}
	reg := &registration{client: client, machineID: "test"}
	tunnel := NewTunnelClient(cfg, reg.machineID, "", k, store, nil)
	if hb, err := tunnel.heartbeat(ctx, reg); err != nil || int(hb.GetActiveRunCount()) != len(want) || !slices.Equal(hb.GetHeldRunIds(), want) {
		t.Errorf("lease-only heartbeat reported %d leases, %d active; want %d: %v", len(hb.GetHeldRunIds()), hb.GetActiveRunCount(), len(want), err)
	}
	// Two starts already persisted, one beyond the original 256-row cut.
	reg.claims = &claimPool{starts: map[string]*claimStart{"z": {}, "run-001": {}, "a": {}, "run-257": {}}}
	want = append(want, "a", "z")
	for range 2 {
		hb, err := tunnel.heartbeat(ctx, reg)
		if err != nil || int(hb.GetActiveRunCount()) != len(want) || !slices.Equal(hb.GetHeldRunIds(), want) {
			t.Errorf("heartbeat reported %d leases and %d active, want %d in stable order: %v",
				len(hb.GetHeldRunIds()), hb.GetActiveRunCount(), len(want), err)
		}
		if err := tunnel.claimRuns(ctx, reg); err != nil || client.claim.GetMaxClaims() != 1 ||
			!slices.Equal(client.claim.GetHeldRunIds(), want) {
			t.Errorf("claim reported %d leases and %d slots, want %d leases and 1 slot: %v",
				len(client.claim.GetHeldRunIds()), client.claim.GetMaxClaims(), len(want), err)
		}
	}
}
