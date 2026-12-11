package core

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"agentd.dev/agentd/internal/store/sqlite"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

type subscriberReadProbe struct {
	*sqlite.Store
	reads chan uint64
}

func (s *subscriberReadProbe) ListRecordsAfter(ctx context.Context, streamID string, afterSeq uint64, limit int64) ([]*pb.RecordEnvelope, error) {
	records, err := s.Store.ListRecordsAfter(ctx, streamID, afterSeq, limit)
	s.reads <- afterSeq
	return records, err
}

func TestSubscriberDirectDeliveryAndSequenceGap(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	st, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	const streamID = "stream"
	if err := st.CreateEventStream(ctx, streamID, "", "run", "session"); err != nil {
		t.Fatal(err)
	}
	store := &subscriberReadProbe{Store: st, reads: make(chan uint64, 16)}
	k := NewKernel(nil, nil, store, nil)
	k.pumps[&activeRun{streamID: streamID}] = struct{}{}

	a, b := make(chan uint64, 4), make(chan uint64, 4)
	exits := make(chan error, 2)
	for _, emitted := range []chan uint64{a, b} {
		go func() {
			exits <- k.Subscribe(ctx, streamID, 0, true, func(rec *pb.RecordEnvelope) error {
				seq := rec.GetSeq()
				rec.Seq = 999 // Exercise separate ownership for every subscriber.
				emitted <- seq
				return nil
			})
		}()
	}
	expect := func(ch <-chan uint64, want uint64) {
		t.Helper()
		select {
		case got := <-ch:
			if got != want {
				t.Fatalf("seq = %d, want %d", got, want)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	expect(store.reads, 0)
	expect(store.reads, 0)
	first := &pb.RecordEnvelope{StreamId: streamID, Seq: 1}
	if err := st.AppendRecord(ctx, first); err != nil {
		t.Fatal(err)
	}
	k.broadcast(first)
	expect(a, 1)
	expect(b, 1)
	select {
	case seq := <-store.reads:
		t.Fatalf("normal direct delivery read SQLite after seq %d", seq)
	default:
	}

	second := &pb.RecordEnvelope{StreamId: streamID, Seq: 2}
	third := &pb.RecordEnvelope{StreamId: streamID, Seq: 3}
	if err := st.AppendRecords(ctx, []*pb.RecordEnvelope{second, third}); err != nil {
		t.Fatal(err)
	}
	k.broadcast(third)
	expect(store.reads, 1)
	expect(store.reads, 1)
	for seq := uint64(2); seq <= 3; seq++ {
		expect(a, seq)
		expect(b, seq)
	}
	cancel()
	for range 2 {
		if err := <-exits; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	}
}
