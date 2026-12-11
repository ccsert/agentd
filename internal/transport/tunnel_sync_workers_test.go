package transport

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/events"
	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/store/sqlite"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
	"golang.org/x/sync/errgroup"
)

type countingSyncStore struct {
	spi.Store
	wal, terminals, localRuns, localWAL atomic.Int32
}

func (s *countingSyncStore) ListUnackedEventStreams(ctx context.Context, limit int64) ([]spi.UnackedStream, error) {
	s.wal.Add(1)
	return s.Store.ListUnackedEventStreams(ctx, limit)
}

func (s *countingSyncStore) ListReadyTerminalAttempts(ctx context.Context, limit int64) ([]spi.TerminalAttempt, error) {
	s.terminals.Add(1)
	return s.Store.ListReadyTerminalAttempts(ctx, limit)
}

func (s *countingSyncStore) ListPendingLocalRunSyncs(ctx context.Context, limit int64) ([]spi.PendingLocalRunSync, error) {
	s.localRuns.Add(1)
	return s.Store.ListPendingLocalRunSyncs(ctx, limit)
}

func (s *countingSyncStore) ListUnackedLocalEventStreams(ctx context.Context, limit int64) ([]spi.LocalUnackedStream, error) {
	s.localWAL.Add(1)
	return s.Store.ListUnackedLocalEventStreams(ctx, limit)
}

type syncWorkerPlane struct {
	agentdv1connect.UnimplementedControlPlaneServiceHandler
	push     func(context.Context, string, []*pb.RecordEnvelope) (uint64, error)
	complete chan *pb.CompleteRunRequest
}

func (p *syncWorkerPlane) PushEvents(ctx context.Context, req *connect.Request[pb.PushEventsRequest]) (*connect.Response[pb.PushEventsResponse], error) {
	seq, err := p.push(ctx, req.Msg.GetRunId(), req.Msg.GetRecords())
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&pb.PushEventsResponse{AckedSeq: seq}), nil
}

func (p *syncWorkerPlane) PushLocalEvents(ctx context.Context, req *connect.Request[pb.PushLocalEventsRequest]) (*connect.Response[pb.PushLocalEventsResponse], error) {
	seq, err := p.push(ctx, req.Msg.GetRunId(), req.Msg.GetRecords())
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&pb.PushLocalEventsResponse{AckedSeq: seq}), nil
}

func (p *syncWorkerPlane) CompleteRun(ctx context.Context, req *connect.Request[pb.CompleteRunRequest]) (*connect.Response[pb.CompleteRunResponse], error) {
	select {
	case p.complete <- req.Msg:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return connect.NewResponse(&pb.CompleteRunResponse{Accepted: true}), nil
}

func (p *syncWorkerPlane) SyncLocalRun(context.Context, *connect.Request[pb.SyncLocalRunRequest]) (*connect.Response[pb.SyncLocalRunResponse], error) {
	return connect.NewResponse(&pb.SyncLocalRunResponse{Accepted: true}), nil
}

func runSyncWorkersForTest(t *testing.T, tunnel *TunnelClient) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	group, ctx := errgroup.WithContext(ctx)
	reg := &registration{client: tunnel.unary, machineID: "test-machine", leaseTTL: time.Minute}
	stopSync := tunnel.startSyncWorkers(group, ctx, reg, nil)
	t.Cleanup(func() {
		cancel()
		if err := group.Wait(); !errors.Is(err, context.Canceled) {
			t.Errorf("sync workers exit: %v", err)
		}
		stopSync()
		if tunnel.syncEvents.active.Load() != nil {
			t.Error("sync workers retained their event wakeups")
		}
	})
}

func TestTunnelSyncWorkersIdleAndWake(t *testing.T) {
	store, kernel, bus := hybridFixture(t)
	counted := &countingSyncStore{Store: store}
	pushed := make(chan time.Time, 1)
	plane := &syncWorkerPlane{complete: make(chan *pb.CompleteRunRequest, 1)}
	plane.push = func(_ context.Context, _ string, records []*pb.RecordEnvelope) (uint64, error) {
		pushed <- time.Now()
		return records[len(records)-1].GetSeq(), nil
	}
	server := hybridHTTPServer(t, plane)
	tunnel := NewTunnelClient(config.Config{ControlPlaneEndpoint: server.URL}, "machine", "", kernel, counted, nil).WithEventBus(bus)
	runSyncWorkersForTest(t, tunnel)

	checks := []*atomic.Int32{&counted.wal, &counted.terminals, &counted.localRuns, &counted.localWAL}
	waitHybrid(t, "initial scans", func() bool {
		for _, counter := range checks {
			if counter.Load() == 0 {
				return false
			}
		}
		return true
	})
	time.Sleep(time.Second)
	for i, counter := range checks {
		if count := counter.Load(); count != 1 {
			t.Fatalf("idle worker %d scanned %d times, want 1", i, count)
		}
	}

	run := seedWALUpload(t, store, "terminal", false, 1)
	if err := store.EnqueueTerminal(t.Context(), &pb.CompleteRunRequest{RunId: run.RunID, LeaseEpoch: run.LeaseEpoch}); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	bus.Publish(t.Context(), spi.Event{Kind: spi.EventRecordAppended, RunID: run.RunID, StreamID: run.StreamID})
	select {
	case at := <-pushed:
		if delay := at.Sub(start); delay >= 100*time.Millisecond {
			t.Fatalf("event-to-push delay = %v", delay)
		}
	case <-time.After(100 * time.Millisecond):
		t.Fatal("record event did not wake PushEvents within 100ms")
	}
	select {
	case req := <-plane.complete:
		if req.GetRunId() != run.RunID {
			t.Fatalf("unexpected completion: %v", req)
		}
	case <-time.After(time.Second):
		t.Fatal("WAL acknowledgment did not wake the terminal worker")
	}
}

func TestTunnelWALUploadsKeepOtherRunsMoving(t *testing.T) {
	for _, tc := range []struct {
		name  string
		local bool
	}{{"remote", false}, {"local", true}} {
		t.Run(tc.name, func(t *testing.T) {
			store, kernel, bus := hybridFixture(t)
			started, finished := make(chan struct{}), make(chan struct{})
			var slowCalls atomic.Int32
			var healthySeq atomic.Uint64
			plane := &syncWorkerPlane{push: func(ctx context.Context, id string, records []*pb.RecordEnvelope) (uint64, error) {
				if id == "slow" {
					if slowCalls.Add(1) != 1 {
						t.Error("slow stream was uploaded more than once")
						return 0, errors.New("duplicate slow push")
					}
					close(started)
					defer close(finished)
					select {
					case <-time.After(300 * time.Millisecond):
					case <-ctx.Done():
						return 0, ctx.Err()
					}
				} else {
					for _, record := range records {
						if want := healthySeq.Add(1); record.GetSeq() != want {
							t.Errorf("healthy stream seq = %d, want %d", record.GetSeq(), want)
						}
					}
				}
				return records[len(records)-1].GetSeq(), nil
			}}
			server := hybridHTTPServer(t, plane)
			tunnel := NewTunnelClient(config.Config{ControlPlaneEndpoint: server.URL}, "machine", "", kernel, store, nil).WithEventBus(bus)
			seedWALUpload(t, store, "slow", tc.local, 1)
			runSyncWorkersForTest(t, tunnel)
			select {
			case <-started:
			case <-time.After(time.Second):
				t.Fatal("initial scan did not start the slow upload")
			}
			// The healthy run appears after the first (slow) RPC is in flight.
			healthy := seedWALUpload(t, store, "healthy", tc.local, 205)
			bus.Publish(t.Context(), spi.Event{Kind: spi.EventRecordAppended, RunID: healthy.RunID, StreamID: healthy.StreamID})
			waitHybrid(t, "healthy run's three WAL batches", func() bool {
				_, acked, _ := store.GetStreamCursor(t.Context(), healthy.StreamID)
				return acked == 205
			})
			select {
			case <-finished:
				t.Fatal("healthy run was unable to drain while the slow upload was in flight")
			default:
			}
		})
	}
}

func seedWALUpload(t *testing.T, store *sqlite.Store, id string, local bool, count uint64) spi.RunRecord {
	t.Helper()
	mode := pb.LocalSyncMode_LOCAL_SYNC_MODE_OFF
	if local {
		mode = fullSync
	}
	run := seedHybridRun(t, store, id, mode)
	if !local {
		run.LeaseEpoch = 1
		if err := store.UpsertRun(t.Context(), run); err != nil {
			t.Fatal(err)
		}
	}
	records := make([]*pb.RecordEnvelope, 0, count-1)
	for seq := uint64(2); seq <= count; seq++ {
		records = append(records, &pb.RecordEnvelope{
			RunId: id, SessionId: run.SessionID, StreamId: run.StreamID, Seq: seq,
		})
	}
	if err := store.AppendRecords(t.Context(), records); err != nil {
		t.Fatal(err)
	}
	return run
}

type countingSyncBus struct {
	*events.Bus
	subscribed int
}

func (b *countingSyncBus) Subscribe(handler spi.EventHandler) {
	b.subscribed++
	b.Bus.Subscribe(handler)
}

func TestTunnelSyncEventRelayDetachesBetweenSessions(t *testing.T) {
	bus := &countingSyncBus{Bus: events.NewBus()}
	relay := &tunnelSyncEvents{}
	var previous chan struct{}
	for range 3 {
		wake := &syncWakeups{wal: make(chan struct{}, 1)}
		stop := relay.listen(bus, wake)
		ev := spi.Event{Kind: spi.EventRecordAppended}
		bus.Publish(t.Context(), ev)
		select {
		case <-wake.wal:
		default:
			t.Fatal("current session did not receive its wakeup")
		}
		stop()
		bus.Publish(t.Context(), ev)
		select {
		case <-wake.wal:
			t.Fatal("detached session received a wakeup")
		case <-previous:
			t.Fatal("previous session received a wakeup")
		default:
		}
		previous = wake.wal
	}
	if bus.subscribed != 1 || relay.active.Load() != nil {
		t.Fatalf("relay retained a session or registered multiple callbacks: subscriptions=%d", bus.subscribed)
	}
}
