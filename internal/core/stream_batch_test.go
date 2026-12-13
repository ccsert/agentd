package core_test

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/store/sqlite"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

type walWrite struct {
	records []*pb.RecordEnvelope
	batch   bool
}

type streamTracingStore struct {
	*sqlite.Store
	writes       chan walWrite
	beforeSingle func(*pb.RecordEnvelope)
	batchError   error
}

func (s *streamTracingStore) AppendRecord(ctx context.Context, rec *pb.RecordEnvelope) error {
	if s.beforeSingle != nil {
		s.beforeSingle(rec)
	}
	err := s.Store.AppendRecord(ctx, rec)
	s.writes <- walWrite{records: []*pb.RecordEnvelope{rec}}
	return err
}

func (s *streamTracingStore) AppendRecords(ctx context.Context, records []*pb.RecordEnvelope) error {
	if s.batchError != nil {
		return s.batchError
	}
	err := s.Store.AppendRecords(ctx, records)
	s.writes <- walWrite{records: append([]*pb.RecordEnvelope(nil), records...), batch: true}
	return err
}

func startStreamTestRun(t *testing.T, st spi.Store, initial ...*pb.RecordEnvelope) (*core.Kernel, *pb.StartRunResponse, *fakeSession) {
	t.Helper()
	session := &fakeSession{events: make(chan *pb.RecordEnvelope, max(256, len(initial)))}
	for _, event := range initial {
		session.events <- event
	}
	reg := spi.NewRuntimeRegistry()
	reg.MustRegister(&sessionDriver{session: session})
	k := core.NewKernel(reg, nil, st, nil)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := k.Shutdown(ctx); err != nil {
			t.Error(err)
		}
	})
	run, err := k.StartRun(t.Context(), &pb.RunSpec{
		RunId: "batched-run", RuntimeId: "fake",
		RunCredentials: map[string]string{"key": "stream-test-secret"},
	}, 0)
	if err != nil {
		t.Fatal(err)
	}
	return k, run, session
}

func batchDelta(text string) *pb.RecordEnvelope {
	return &pb.RecordEnvelope{Payload: &pb.RecordEnvelope_SemanticEvent{SemanticEvent: &pb.SemanticEvent{
		Kind: pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA, Text: text,
	}}}
}

func awaitStreamValue[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for stream")
		var zero T
		return zero
	}
}

func TestStreamMicrobatchCommitsBeforeControlAndTerminal(t *testing.T) {
	st := openRecoveryStore(t, filepath.Join(t.TempDir(), "state.db"))
	beforeRequest, releaseRequest := make(chan struct{}), make(chan struct{})
	var requestOnce sync.Once
	openRequest := func() { requestOnce.Do(func() { close(releaseRequest) }) }
	defer openRequest()
	var afterRequest sync.Once
	afterWrite, releaseWrite := make(chan struct{}), make(chan struct{})
	defer afterRequest.Do(func() { close(releaseWrite) })

	trace := &streamTracingStore{
		Store: st, writes: make(chan walWrite, 48),
		beforeSingle: func(rec *pb.RecordEnvelope) {
			switch rec.GetControlEvent().GetKind() {
			case requested:
				close(beforeRequest)
				<-releaseRequest
			case pb.ControlEventKind_CONTROL_EVENT_KIND_RUNTIME_ENDED:
				close(afterWrite)
				<-releaseWrite
			}
		},
	}
	// Keep the request and runtime terminal queued behind ordinary output.
	events := make([]*pb.RecordEnvelope, 0, 39)
	for range 35 {
		events = append(events, batchDelta("stream-test-secret"))
	}
	events = append(events, interactionRecord(requested, &pb.InteractionRequest{RequestId: "approval", Kind: "approval"}))
	events = append(events, batchDelta("after request"))
	events = append(events, &pb.RecordEnvelope{Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
		Kind:     pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL,
		RunState: pb.RunState_RUN_STATE_SUCCEEDED,
	}}})

	k, run, _ := startStreamTestRun(t, trace, events...)
	awaitStreamValue(t, beforeRequest)
	var batches, total int
	for total < 35 {
		w := awaitStreamValue(t, trace.writes)
		if !w.batch || len(w.records) > 32 {
			t.Fatalf("unexpected ordinary output write: %+v", w)
		}
		for _, rec := range w.records {
			total++
			if rec.GetSeq() != uint64(total) || strings.Contains(rec.GetSemanticEvent().GetText(), "stream-test-secret") {
				t.Fatalf("ordinary output %d = %v", total, rec)
			}
		}
		batches++
	}
	if batches >= total {
		t.Fatalf("ordinary output was not coalesced: %d writes for %d records", batches, total)
	}
	if latest, _, err := st.GetStreamCursor(t.Context(), run.GetStreamId()); err != nil || latest != 35 {
		t.Fatalf("cursor at interaction boundary = %d, err = %v", latest, err)
	}
	openRequest()
	request := awaitStreamValue(t, trace.writes)
	if request.batch || len(request.records) != 1 || request.records[0].GetControlEvent().GetKind() != requested {
		t.Fatalf("interaction was not written immediately: %+v", request)
	}
	awaitStreamValue(t, afterWrite)
	if got, err := st.InspectRun(t.Context(), run.GetRunId()); err != nil ||
		got.State != pb.RunState_RUN_STATE_WAITING_INTERACTION || len(got.PendingInteractions) != 1 {
		t.Fatalf("pending approval = %+v, err = %v", got, err)
	}
	if latest, _, err := st.GetStreamCursor(t.Context(), run.GetStreamId()); err != nil || latest != 37 {
		t.Fatalf("cursor at terminal boundary = %d, err = %v", latest, err)
	}
	afterRequest.Do(func() { close(releaseWrite) })

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var received []*pb.RecordEnvelope
	if err := k.Subscribe(ctx, run.GetStreamId(), 35, true, func(rec *pb.RecordEnvelope) error {
		received = append(received, rec)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(received) != 4 || received[2].GetSeq() != 38 || received[3].GetSeq() != 39 ||
		received[2].GetControlEvent().GetKind() != pb.ControlEventKind_CONTROL_EVENT_KIND_RUNTIME_ENDED ||
		received[3].GetControlEvent().GetKind() != pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL ||
		received[3].GetControlEvent().GetRunState() != pb.RunState_RUN_STATE_SUCCEEDED {
		t.Fatalf("durable tail = %v", received)
	}
}

func TestStreamMicrobatchIdleAndStoreFallback(t *testing.T) {
	for _, batch := range []bool{true, false} {
		name := "single fallback"
		if batch {
			name = "idle batch"
		}
		t.Run(name, func(t *testing.T) {
			trace := &streamTracingStore{
				Store: openRecoveryStore(t, filepath.Join(t.TempDir(), "state.db")), writes: make(chan walWrite, 4),
			}
			var store spi.Store = trace
			if !batch {
				store = struct{ spi.Store }{trace}
			}
			_, run, session := startStreamTestRun(t, store)
			session.events <- batchDelta("first")
			w := awaitStreamValue(t, trace.writes)
			if w.batch != batch || len(w.records) != 1 || w.records[0].GetSeq() != 1 {
				t.Fatalf("idle write = %+v", w)
			}
			session.events <- batchDelta("last")
			if err := session.Abort(t.Context(), ""); err != nil {
				t.Fatal(err)
			}
			w = awaitStreamValue(t, trace.writes)
			if w.batch != batch || len(w.records) != 1 || w.records[0].GetSeq() != 2 ||
				w.records[0].GetStreamId() != run.GetStreamId() {
				t.Fatalf("write on close = %+v", w)
			}
		})
	}
}

func TestStreamFailedBatchDoesNotAdvanceTerminalSequence(t *testing.T) {
	st := openRecoveryStore(t, filepath.Join(t.TempDir(), "state.db"))
	trace := &streamTracingStore{Store: st, batchError: errors.New("batch failed"), writes: make(chan walWrite, 4)}
	k, run, _ := startStreamTestRun(t, trace, batchDelta("uncommitted"), batchDelta("also uncommitted"))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var received []*pb.RecordEnvelope
	if err := k.Subscribe(ctx, run.GetStreamId(), 0, true, func(rec *pb.RecordEnvelope) error {
		received = append(received, rec)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(received) != 1 || received[0].GetSeq() != 1 ||
		received[0].GetControlEvent().GetRunState() != pb.RunState_RUN_STATE_FAILED {
		t.Fatalf("durable tail after failed batch = %v", received)
	}
}

type streamReadTrace struct {
	*sqlite.Store
	reads atomic.Int64
	first func(ctx context.Context)
}

func (s *streamReadTrace) ListRecordsAfter(ctx context.Context, streamID string, afterSeq uint64, limit int64) ([]*pb.RecordEnvelope, error) {
	if s.reads.Add(1) == 1 {
		s.first(ctx)
	}
	return s.Store.ListRecordsAfter(ctx, streamID, afterSeq, limit)
}

func TestStreamLivePushDeduplicatesReplayAndRecoversOverflow(t *testing.T) {
	initial, allowReplay := make(chan struct{}), make(chan struct{})
	firstEmit, allowEmit := make(chan struct{}), make(chan struct{})
	trace := &streamReadTrace{
		Store: openRecoveryStore(t, filepath.Join(t.TempDir(), "state.db")),
		first: func(ctx context.Context) {
			close(initial)
			select {
			case <-allowReplay:
			case <-ctx.Done():
			}
		},
	}
	k, run, sess := startStreamTestRun(t, trace)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	const total = 192
	received := make(chan uint64, total+1)
	done := make(chan error, 1)
	go func() {
		done <- k.Subscribe(ctx, run.GetStreamId(), 0, true, func(rec *pb.RecordEnvelope) error {
			seq := rec.GetSeq()
			received <- seq
			if seq == 1 {
				close(firstEmit)
				select {
				case <-allowEmit:
				case <-ctx.Done():
				}
			}
			rec.Seq = 999 // Callers own their delivered record.
			return nil
		})
	}()
	awaitStreamValue(t, initial)
	sess.events <- batchDelta("before replay")
	awaitHookCondition(t, func() bool {
		seq, _, err := trace.GetStreamCursor(ctx, run.GetStreamId())
		return err == nil && seq == 1
	})
	close(allowReplay)
	awaitStreamValue(t, firstEmit)
	for range total - 1 {
		sess.events <- batchDelta("burst")
	}
	awaitHookCondition(t, func() bool {
		seq, _, err := trace.GetStreamCursor(ctx, run.GetStreamId())
		return err == nil && seq == total
	})
	close(allowEmit)
	for want := uint64(1); want <= total; want++ {
		if seq := awaitStreamValue(t, received); seq != want {
			t.Fatalf("received seq %d, want %d", seq, want)
		}
	}
	if got := trace.reads.Load(); got < 2 {
		t.Fatalf("overflow did not replay WAL, calls = %d", got)
	}
	cancel()
	if err := awaitStreamValue(t, done); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
