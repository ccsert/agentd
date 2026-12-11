package core_test

import (
	"context"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/store/sqlite"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

type benchmarkStream struct {
	*fakeSession
	id string
}

func (s *benchmarkStream) StreamID() string { return s.id }

type benchmarkStreamDriver struct {
	fakeDriver
	streams map[string]*benchmarkStream
}

func (d *benchmarkStreamDriver) OpenSession(_ context.Context, req spi.OpenRequest) (spi.RuntimeSession, error) {
	return d.streams[req.Spec.GetRunId()], nil
}

type benchmarkStreamStore struct {
	*sqlite.Store
	ready chan struct{}
	reads atomic.Uint64
}

func (s *benchmarkStreamStore) ListRecordsAfter(ctx context.Context, streamID string, afterSeq uint64, limit int64) ([]*pb.RecordEnvelope, error) {
	records, err := s.Store.ListRecordsAfter(ctx, streamID, afterSeq, limit)
	s.reads.Add(1)
	select {
	case s.ready <- struct{}{}:
	default:
	}
	return records, err
}

func BenchmarkStreamWAL(b *testing.B) {
	const runs = 4
	ctx, cancel := context.WithTimeout(b.Context(), 30*time.Second)
	defer cancel()
	st, err := sqlite.Open(ctx, filepath.Join(b.TempDir(), "state.db"))
	if err != nil {
		b.Fatal(err)
	}
	defer st.Close()
	store := &benchmarkStreamStore{Store: st, ready: make(chan struct{}, runs)}
	driver := &benchmarkStreamDriver{streams: make(map[string]*benchmarkStream)}
	reg := spi.NewRuntimeRegistry()
	reg.MustRegister(driver)
	k := core.NewKernel(reg, nil, store, nil)
	defer func() {
		shutdown, done := context.WithTimeout(context.Background(), 5*time.Second)
		defer done()
		if err := k.Shutdown(shutdown); err != nil {
			b.Error(err)
		}
	}()

	// One operation is 128 records spread over four streams, each with a live
	// subscriber. The end marker ensures the measured records were delivered.
	const perStream = 32
	total := uint64(b.N * perStream)
	end := fmt.Errorf("all benchmark records received")
	readers := make(chan error, runs)
	for i := range runs {
		id := fmt.Sprintf("bench-%d", i)
		session := &benchmarkStream{fakeSession: &fakeSession{events: make(chan *pb.RecordEnvelope, 256)}, id: id + "-stream"}
		driver.streams[id] = session
		run, err := k.StartRun(ctx, &pb.RunSpec{RunId: id, RuntimeId: driver.ID()}, 0)
		if err != nil {
			b.Fatal(err)
		}
		go func() {
			var want uint64 = 1
			readers <- k.Subscribe(ctx, run.GetStreamId(), 0, true, func(rec *pb.RecordEnvelope) error {
				if rec.GetSeq() != want {
					return fmt.Errorf("seq = %d, want %d", rec.GetSeq(), want)
				}
				if want == total {
					return end
				}
				want++
				return nil
			})
		}()
		select {
		case <-store.ready:
		case <-ctx.Done():
			b.Fatal(ctx.Err())
		}
	}
	start := make(chan struct{})
	event := &pb.RecordEnvelope{Payload: &pb.RecordEnvelope_SemanticEvent{SemanticEvent: &pb.SemanticEvent{
		Kind: pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA, Text: "streaming output",
	}}}
	var producers sync.WaitGroup
	for _, session := range driver.streams {
		producers.Go(func() {
			<-start
			for range total {
				select {
				case session.events <- event:
				case <-ctx.Done():
					return
				}
			}
		})
	}
	b.ReportAllocs()
	firstReads := store.reads.Load()
	b.ResetTimer()
	close(start)
	producers.Wait()
	for range runs {
		if err := <-readers; err != end {
			b.Error(err)
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(total*runs)/b.Elapsed().Seconds(), "records/s")
	b.ReportMetric(float64(store.reads.Load()-firstReads)/float64(total*runs), "wal-reads/record")
}
