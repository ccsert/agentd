package core

import (
	"context"
	"errors"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

type liveTextFixture struct{ spi.RuntimeSession }

func (*liveTextFixture) AssistantPreview() (string, uint64, <-chan struct{}) {
	return "prefix sensitive-value", 7, make(chan struct{})
}

func TestAssistantPreviewLocalRedactionAndScope(t *testing.T) {
	ar := &activeRun{origin: originLocal, session: &liveTextFixture{}, streamID: "stream", redactor: NewRedactor("sensitive-value")}
	k := &Kernel{activeRuns: map[string]*activeRun{"run": ar}}
	read := func(stream string, mode pb.CollaborationMode, generating bool) *pb.GetRunResponse {
		r := &pb.GetRunResponse{RunId: "run", StreamId: stream, CollaborationMode: mode, Activity: &pb.SessionActivity{IsGenerating: generating}, LatestSeq: 4}
		k.AttachAssistantPreview(r)
		if r.LatestSeq != 4 {
			t.Fatal("preview moved durable cursor")
		}
		return r
	}
	if r := read("stream", localOnly, true); r.AssistantPreview != "prefix [REDACTED]" || r.AssistantPreviewRevision != 7 {
		t.Fatal("redaction or revision missing")
	}
	if read("new", localOnly, true).AssistantPreview != "" || read("stream", shared, true).AssistantPreview != "" || read("stream", localOnly, false).AssistantPreview != "" {
		t.Fatal("preview escaped run, scope or turn")
	}
	ar.origin = originRemote
	if read("stream", localOnly, true).AssistantPreview != "" {
		t.Fatal("remote preview")
	}
}

type previewStore struct {
	spi.Store
	reads chan struct{}
}

func (s previewStore) GetRunHybridMeta(context.Context, string) (spi.RunHybridMeta, bool, error) {
	return spi.RunHybridMeta{CollaborationMode: localOnly, Origin: originLocal}, true, nil
}
func (s previewStore) ListRecordsAfter(context.Context, string, uint64, int64) ([]*pb.RecordEnvelope, error) {
	s.reads <- struct{}{}
	return nil, nil
}

type signalPreview struct {
	spi.RuntimeSession
	ready chan struct{}
}

func (s signalPreview) AssistantPreview() (string, uint64, <-chan struct{}) { return "", 2, s.ready }

func TestPreviewWakeDoesNotEmitOrSkipReplay(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	p := signalPreview{ready: make(chan struct{})}
	st := previewStore{reads: make(chan struct{}, 2)}
	k := NewKernel(nil, nil, st, nil)
	ar := &activeRun{runID: "run", streamID: "stream", origin: originLocal, session: p, redactor: NewRedactor()}
	k.activeRuns["run"] = ar
	k.pumps[ar] = struct{}{}
	errs := make(chan error, 2)
	subscribe := func(rev uint64) {
		errs <- k.SubscribeUntilPreview(ctx, "run", "stream", 0, rev, func(*pb.RecordEnvelope) error { return errors.New("unexpected preview in WAL") })
	}
	subscribe(1)
	if err := <-errs; err != nil {
		t.Fatal(err)
	}
	if len(st.reads) != 1 {
		t.Fatal("skipped replay for stale preview")
	}
	<-st.reads
	go subscribe(2)
	select {
	case <-st.reads:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	close(p.ready)
	if err := <-errs; err != nil {
		t.Fatal(err)
	}
	if len(k.subscribers) > 0 {
		t.Fatal("leaked subscription")
	}
}
