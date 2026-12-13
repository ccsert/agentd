package transport

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
	"golang.org/x/sync/errgroup"
)

type renewalPlane struct {
	agentdv1connect.UnimplementedControlPlaneServiceHandler
	renew func(context.Context, string) error
}

func (p *renewalPlane) RenewLease(ctx context.Context, req *connect.Request[pb.RenewLeaseRequest]) (*connect.Response[pb.RenewLeaseResponse], error) {
	if err := p.renew(ctx, req.Msg.GetRunId()); err != nil {
		return nil, err
	}
	return connect.NewResponse(&pb.RenewLeaseResponse{Lease: &pb.LeaseRef{RunId: req.Msg.GetRunId(), LeaseEpoch: req.Msg.GetLeaseEpoch() + 1}}), nil
}

func renewalFixture(t *testing.T, n int, ttl time.Duration, renew func(context.Context, string) error) (*TunnelClient, func(), func() error) {
	t.Helper()
	store, kernel, bus := hybridFixture(t)
	for i := range n {
		id := fmt.Sprintf("lease-%03d", i)
		run := spi.RunRecord{RunID: id, SessionID: id + "-session", StreamID: id + "-stream", RuntimeID: "fixture", LeaseEpoch: 1, State: pb.RunState_RUN_STATE_RUNNING, StartedAt: time.Unix(int64(i+1), 0)}
		if err := store.UpsertRun(t.Context(), run); err != nil {
			t.Fatal(err)
		}
	}
	server := hybridHTTPServer(t, &renewalPlane{renew: renew})
	tunnel := NewTunnelClient(config.Config{ControlPlaneEndpoint: server.URL, MaxConcurrentRuns: n}, "machine", "", kernel, store, nil).WithEventBus(bus)
	ready := make(chan struct{})
	ctx, cancel := context.WithCancel(t.Context())
	group, ctx := errgroup.WithContext(ctx)
	stop := tunnel.startSyncWorkers(group, ctx, &registration{client: tunnel.unary, machineID: "machine", leaseTTL: ttl}, ready)
	finish := sync.OnceValue(func() error { cancel(); err := group.Wait(); stop(); return err })
	t.Cleanup(func() {
		if err := finish(); !errors.Is(err, context.Canceled) {
			t.Errorf("sync exit: %v", err)
		}
	})
	return tunnel, func() { close(ready) }, finish
}

func TestLeaseRenewalIsolation(t *testing.T) {
	start, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	healthy := make(chan struct{}, 4)
	var first sync.Once
	tunnel, begin, _ := renewalFixture(t, 2, 12*time.Second, func(ctx context.Context, id string) error {
		if id == "lease-000" {
			first.Do(func() { close(start) })
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-release:
				return nil
			}
		}
		healthy <- struct{}{}
		return nil
	})
	begin()
	select {
	case <-start:
	case <-time.After(2 * time.Second):
		t.Fatal("no slow renewal")
	}
	select {
	case <-healthy:
	case <-time.After(time.Second):
		t.Fatal("one stalled renewal blocked the unrelated lease")
	}
	waitHybrid(t, "completed lease persisted independently", func() bool {
		run, err := tunnel.store.GetRun(t.Context(), "lease-001")
		return err == nil && run.LeaseEpoch == 2
	})
}

func TestLeaseRenewalsAboveFirstPage(t *testing.T) {
	const total = 259
	var mu sync.Mutex
	seen := map[string]int{}
	all := make(chan struct{})
	_, start, _ := renewalFixture(t, total, time.Minute, func(_ context.Context, id string) error {
		mu.Lock()
		defer mu.Unlock()
		seen[id]++
		if len(seen) == total && seen[id] == 1 {
			close(all)
		}
		return nil
	})
	start()
	select {
	case <-all:
	case <-time.After(3 * time.Second):
		mu.Lock()
		defer mu.Unlock()
		t.Fatalf("renewed %d/%d live runs", len(seen), total)
	}
}

func TestLeaseRenewalBusyRunCancellation(t *testing.T) {
	renewed := make(chan struct{}, 10)
	tunnel, start, stop := renewalFixture(t, 2, 450*time.Millisecond, func(ctx context.Context, id string) error {
		if id == "lease-000" {
			t.Error("renewal overlapped a WAL upload")
		}
		select {
		case renewed <- struct{}{}:
		case <-ctx.Done():
		}
		return nil
	})
	unlock := tunnel.lockRun("lease-000", true)
	defer unlock()
	start()
	for range 3 {
		select {
		case <-renewed:
		case <-time.After(2 * time.Second):
			t.Fatal("healthy lease did not renew repeatedly while other run held its lock")
		}
	}
	exit := make(chan error, 1)
	go func() { exit <- stop() }()
	select {
	case err := <-exit:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("stop: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("cancel did not release a queued lock waiter")
	}
	tunnel.runLocks.mu.Lock()
	defer tunnel.runLocks.mu.Unlock()
	if len(tunnel.runLocks.runs) != 1 || tunnel.runLocks.runs["lease-000"].refs != 1 {
		t.Fatal("renewal retained per-run locks after cancellation")
	}
}

func TestLeaseRenewalConcurrencyLimit(t *testing.T) {
	started := make(chan string, leaseRenewalConcurrency+2)
	release := make(chan struct{})
	defer close(release)
	_, start, _ := renewalFixture(t, leaseRenewalConcurrency+2, 30*time.Second, func(ctx context.Context, id string) error {
		started <- id
		select {
		case <-release:
		case <-ctx.Done():
			return ctx.Err()
		}
		return nil
	})
	start()
	for range leaseRenewalConcurrency {
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatal("renewal slots not used")
		}
	}
	select {
	case <-started:
		t.Fatal("unbounded lease RPCs")
	case <-time.After(100 * time.Millisecond):
	}
}
