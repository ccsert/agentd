package acp

import (
	"sync"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// recordStream queues records from synchronous SDK callbacks, including replay
// received before OpenSession returns. The Events consumer drains through EOF,
// including records queued after calling Close.
type recordStream struct {
	streamID string
	mu       sync.Mutex
	ready    *sync.Cond
	seq      uint64
	pending  []*agentdv1.RecordEnvelope
	out      chan *agentdv1.RecordEnvelope
	finished bool
	wg       sync.WaitGroup
}

func newRecordStream(streamID string) *recordStream {
	r := &recordStream{streamID: streamID}
	r.ready = sync.NewCond(&r.mu)
	return r
}

func (r *recordStream) append(env *agentdv1.RecordEnvelope) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.finished {
		return
	}
	r.seq++
	env.Seq = r.seq
	env.StreamId = r.streamID
	env.ObservedAt = timestamppb.Now()
	r.pending = append(r.pending, env)
	r.ready.Signal()
}

func (r *recordStream) events() <-chan *agentdv1.RecordEnvelope {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.out == nil {
		if r.finished {
			r.out = make(chan *agentdv1.RecordEnvelope, len(r.pending))
			for _, record := range r.pending {
				r.out <- record
			}
			r.pending = nil
			close(r.out)
		} else {
			r.out = make(chan *agentdv1.RecordEnvelope, 128)
			r.wg.Add(1)
			go r.drain()
		}
	}
	return r.out
}

func (r *recordStream) drain() {
	defer r.wg.Done()
	defer close(r.out)
	for {
		r.mu.Lock()
		for len(r.pending) == 0 && !r.finished {
			r.ready.Wait()
		}
		if len(r.pending) == 0 {
			r.mu.Unlock()
			return
		}
		pending := r.pending
		r.pending = nil
		r.mu.Unlock()
		for _, record := range pending {
			r.out <- record
		}
	}
}

func (r *recordStream) finish() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.finished = true
	r.ready.Signal()
}
