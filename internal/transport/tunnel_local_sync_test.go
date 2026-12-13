package transport

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
)

type snapshotPlane struct {
	*syncWorkerPlane
	accept func(context.Context, string) (bool, error)
}

func (p *snapshotPlane) SyncLocalRun(ctx context.Context, req *connect.Request[pb.SyncLocalRunRequest]) (*connect.Response[pb.SyncLocalRunResponse], error) {
	ok, err := p.accept(ctx, req.Msg.GetRun().GetRunId())
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&pb.SyncLocalRunResponse{Accepted: ok}), nil
}

func TestLocalSyncContinuesPastBlockedRuns(t *testing.T) {
	for _, mode := range []string{"rejected", "unavailable", "in-flight"} {
		t.Run(mode, func(t *testing.T) {
			store, kernel, bus := hybridFixture(t)
			blocked := 65
			if mode == "in-flight" {
				blocked = 1
			}
			for i := range blocked {
				seedHybridRun(t, store, fmt.Sprintf("blocked-%03d", i), fullSync)
			}
			started := make(chan struct{}, 1)
			var calls atomic.Int32
			p := &snapshotPlane{syncWorkerPlane: &syncWorkerPlane{}}
			p.accept = func(ctx context.Context, id string) (bool, error) {
				if id == "healthy" {
					return true, nil
				}
				calls.Add(1)
				signalSync(started)
				switch mode {
				case "in-flight":
					<-ctx.Done()
					return false, ctx.Err()
				case "unavailable":
					return false, connect.NewError(connect.CodeUnavailable, errors.New("retry later"))
				default:
					return false, nil
				}
			}
			p.push = func(ctx context.Context, id string, records []*pb.RecordEnvelope) (uint64, error) {
				if id != "healthy" {
					t.Errorf("pushed unregistered run %s", id)
				}
				return records[len(records)-1].GetSeq(), nil
			}
			server := hybridHTTPServer(t, p)
			tunnel := NewTunnelClient(config.Config{ControlPlaneEndpoint: server.URL}, "machine", "", kernel, store, nil).WithEventBus(bus)
			runSyncWorkersForTest(t, tunnel)
			select {
			case <-started:
			case <-time.After(2 * time.Second):
				t.Fatal("initial snapshot missing")
			}
			healthy := seedHybridRun(t, store, "healthy", fullSync)
			for range 8 {
				bus.Publish(t.Context(), spi.Event{Kind: spi.EventRunStarted, RunID: healthy.RunID})
			}
			deadline := time.Now().Add(3 * time.Second)
			for {
				_, acked, err := store.GetStreamCursor(t.Context(), healthy.StreamID)
				if err != nil {
					t.Fatal(err)
				}
				if acked == 1 {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("healthy WAL never acknowledged behind %d blocked snapshots (%d attempts)", blocked, calls.Load())
				}
				time.Sleep(10 * time.Millisecond)
			}
			if mode == "in-flight" && calls.Load() != 1 {
				t.Fatalf("overlapping snapshot calls: %d", calls.Load())
			}
			pending, err := store.ListPendingLocalRunSyncs(t.Context(), 100)
			if err != nil || len(pending) != blocked {
				t.Fatalf("pending=%d want %d, err=%v", len(pending), blocked, err)
			}
			for _, item := range pending {
				if item.Run.GetRunId() == "healthy" {
					t.Error("healthy snapshot still pending")
				}
			}
		})
	}
}

func TestLocalSyncHonorsStoredDeadlineOnReconnect(t *testing.T) {
	store, kernel, bus := hybridFixture(t)
	run := seedHybridRun(t, store, "retry", metadataSync)
	sent := make(chan time.Time, 2)
	p := &snapshotPlane{syncWorkerPlane: &syncWorkerPlane{}, accept: func(ctx context.Context, id string) (bool, error) {
		select {
		case sent <- time.Now():
		case <-ctx.Done():
			return false, ctx.Err()
		}
		return true, nil
	}}
	server := hybridHTTPServer(t, p)
	tunnel := NewTunnelClient(config.Config{ControlPlaneEndpoint: server.URL}, "machine", "", kernel, store, nil).WithEventBus(bus)
	deadline := time.Now().Add(350 * time.Millisecond)
	if err := store.DeferLocalRunSync(t.Context(), run.RunID, 1, deadline); err != nil {
		t.Fatal(err)
	}
	runSyncWorkersForTest(t, tunnel)
	for range 20 {
		bus.Publish(t.Context(), spi.Event{Kind: spi.EventRunStarted, RunID: run.RunID})
	}
	select {
	case got := <-sent:
		if got.Before(deadline) {
			t.Fatalf("snapshot sent %v early", deadline.Sub(got))
		}
	case <-time.After(2 * time.Second):
		t.Fatal("waited for idle patrol instead of retry deadline")
	}
	waitHybrid(t, "metadata acceptance", func() bool {
		meta, ok, err := store.GetRunHybridMeta(t.Context(), run.RunID)
		return ok && err == nil && meta.AckedSyncRevision == 1
	})
}
