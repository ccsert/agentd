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
)

type contendedSyncPlane struct {
	agentdv1connect.ControlPlaneServiceClient
	seen chan string
}

func (p *contendedSyncPlane) PushEvents(_ context.Context, req *connect.Request[pb.PushEventsRequest]) (*connect.Response[pb.PushEventsResponse], error) {
	p.seen <- req.Msg.GetRunId()
	return connect.NewResponse(&pb.PushEventsResponse{AckedSeq: 1}), nil
}

func (p *contendedSyncPlane) PushLocalEvents(_ context.Context, req *connect.Request[pb.PushLocalEventsRequest]) (*connect.Response[pb.PushLocalEventsResponse], error) {
	p.seen <- req.Msg.GetRunId()
	return connect.NewResponse(&pb.PushLocalEventsResponse{AckedSeq: 1}), nil
}

func (p *contendedSyncPlane) CompleteRun(_ context.Context, req *connect.Request[pb.CompleteRunRequest]) (*connect.Response[pb.CompleteRunResponse], error) {
	p.seen <- req.Msg.GetRunId()
	return connect.NewResponse(&pb.CompleteRunResponse{Accepted: true}), nil
}

// Keep entire pages busy using the same locks as startup, expiry and
// renewal. Independent work and shutdown must not wait for their release.
func TestTunnelSyncSkipsContendedPagesAndDrains(t *testing.T) {
	const busy = 256
	for _, kind := range []string{"remote", "local", "terminal"} {
		t.Run(kind, func(t *testing.T) {
			store, kernel, _ := hybridFixture(t)
			tunnel := NewTunnelClient(config.Config{MaxConcurrentRuns: busy + 1}, "machine", "", kernel, store, nil)
			plane := &contendedSyncPlane{seen: make(chan string, busy+1)}
			reg := &registration{machineID: "machine", client: plane}
			var locks []func()
			for i := 0; i <= busy; i++ {
				id := fmt.Sprintf("sync-%03d", i)
				if kind == "terminal" {
					if err := store.EnqueueTerminal(t.Context(), &pb.CompleteRunRequest{RunId: id, LeaseEpoch: 1, NoEventStream: true}); err != nil {
						t.Fatal(err)
					}
				} else {
					seedWALUpload(t, store, id, kind == "local", 1)
					if kind == "local" {
						if err := store.MarkLocalRunSyncAcked(t.Context(), id, 1); err != nil {
							t.Fatal(err)
						}
					}
				}
				if i < busy {
					locks = append(locks, tunnel.lockRun(id, true))
				}
			}

			ctx, cancel := context.WithCancel(t.Context())
			wake := &syncWakeups{terminal: make(chan struct{}, 1)}
			done := make(chan struct{})
			var workerErr error
			var worker sync.WaitGroup
			worker.Go(func() {
				defer close(done)
				switch kind {
				case "remote":
					workerErr = tunnel.uploadWAL(ctx, reg, time.Hour, wake)
				case "local":
					workerErr = tunnel.uploadLocalWAL(ctx, reg, time.Hour, nil)
				case "terminal":
					workerErr = tunnel.runTerminals(ctx, reg, time.Hour, wake.terminal)
				}
			})
			defer func() {
				cancel()
				select {
				case <-done:
					tunnel.runLocks.mu.Lock()
					for id, lock := range tunnel.runLocks.runs {
						if len(lock.waiters) > 0 {
							t.Errorf("retained a stopped worker on %s", id)
							break
						}
					}
					tunnel.runLocks.mu.Unlock()
				case <-time.After(2 * time.Second):
					t.Error("shutdown waited on other runs' locks")
				}
				for _, unlock := range locks {
					unlock()
				}
				worker.Wait()
				if !errors.Is(workerErr, context.Canceled) {
					t.Errorf("sync stopped with %v", workerErr)
				}
			}()

			await := func(id string) {
				t.Helper()
				select {
				case got := <-plane.seen:
					if got != id {
						t.Fatalf("delivered %s, want %s", got, id)
					}
				case <-time.After(2 * time.Second):
					t.Fatalf("%s was not delivered with %d other runs locked", id, len(locks))
				}
			}
			await("sync-256")
			locks[0]()
			locks = locks[1:]
			await("sync-000")
			waitHybrid(t, "both acknowledgments to reach SQLite", func() bool {
				if kind == "terminal" {
					pending, err := store.ListPendingTerminals(ctx, busy+1)
					return err == nil && len(pending) == busy-1
				}
				for _, id := range []string{"sync-000", "sync-256"} {
					_, acked, err := store.GetStreamCursor(ctx, id+"-stream")
					if err != nil || acked != 1 {
						return false
					}
				}
				return true
			})
		})
	}
}

func TestTunnelRunLockNotifiesAllWaitingSchedulers(t *testing.T) {
	tunnel := &TunnelClient{}
	unlock := tunnel.lockRun("busy", true)
	wal, renewal, stopped := make(chan struct{}, 2), make(chan struct{}, 2), make(chan struct{}, 2)
	for _, ch := range []chan struct{}{wal, renewal, stopped, wal} {
		if tunnel.acquireRunLock(t.Context(), "busy", false, ch) != nil {
			t.Fatal("acquired a held lock")
		}
	}
	tunnel.runLocks.detach(stopped)
	unlock()
	if len(wal) != 1 || len(renewal) != 1 || len(stopped) != 0 || tunnel.runLocks.count() != 0 {
		t.Fatalf("wakeups: WAL=%d renewal=%d stopped=%d locks=%d", len(wal), len(renewal), len(stopped), tunnel.runLocks.count())
	}
}

func TestPollCommandsIncludesLaterRemoteAndSharedRuns(t *testing.T) {
	const count = 257
	store, kernel, _ := hybridFixture(t)
	tunnel := NewTunnelClient(config.Config{MaxConcurrentRuns: 2 * count, MaxRemoteConcurrentRuns: count}, "machine", "", kernel, store, nil)
	want := make(map[string]bool)
	for i := range count {
		for _, origin := range []string{"remote", "shared"} {
			id := fmt.Sprintf("%s-%03d", origin, i)
			run := spi.RunRecord{RunID: id, StreamID: id + "-stream", SessionID: id, State: pb.RunState_RUN_STATE_RUNNING}
			if origin == "remote" {
				run.LeaseEpoch = 1
			}
			if err := store.UpsertRun(t.Context(), run); err != nil {
				t.Fatal(err)
			}
			if origin == "shared" {
				if err := store.UpsertRunHybridMeta(t.Context(), spi.RunHybridMeta{
					RunID: id, Origin: pb.RunOrigin_RUN_ORIGIN_LOCAL, CollaborationMode: sharedMode, LocalSyncMode: fullSync,
				}); err != nil {
					t.Fatal(err)
				}
			}
			want[id] = true
		}
	}
	plane := &pollCommandPlane{poll: func(req *pb.PollCommandsRequest) []*pb.CommandEnvelope {
		if req.GetWaitSeconds() != 0 {
			t.Error("used a long poll despite a busy run")
		}
		for _, id := range req.GetActiveRunIds() {
			if !want[id] {
				t.Fatalf("polled busy or duplicate run %s", id)
			}
			delete(want, id)
		}
		return nil
	}}
	poller := newCommandPoller(tunnel, &registration{machineID: "machine", client: plane})
	poller.inFlight["remote-000"] = true
	delete(want, "remote-000")
	if err := poller.poll(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(want) != 0 {
		t.Fatalf("missed %d eligible runs across pages", len(want))
	}
}
