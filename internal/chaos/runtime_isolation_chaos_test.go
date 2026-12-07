package chaos_test

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/store/sqlite"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func newIsolationKernel(t *testing.T, ctx context.Context, driver spi.RuntimeDriver) (*core.Kernel, *sqlite.Store) {
	t.Helper()
	st, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	runtimes := spi.NewRuntimeRegistry()
	runtimes.MustRegister(driver)
	k := core.NewKernel(runtimes, spi.NewWorkspaceRegistry(pb.WorkspaceMode_WORKSPACE_MODE_UNSPECIFIED), st, nil)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := errors.Join(k.Shutdown(ctx), st.Close()); err != nil {
			t.Errorf("close isolation kernel: %v", err)
		}
	})
	return k, st
}

func awaitIsolationCondition(t *testing.T, ctx context.Context, description string, ready func() bool) {
	t.Helper()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for !ready() {
		select {
		case <-ctx.Done():
			t.Fatalf("wait for %s: %v", description, ctx.Err())
		case <-ticker.C:
		}
	}
}

type isolationWAL struct {
	streamID string
	seq      uint64
}

func (w *isolationWAL) wait(t *testing.T, ctx context.Context, st *sqlite.Store, description string, match func(*pb.RecordEnvelope) bool) *pb.RecordEnvelope {
	t.Helper()
	var found *pb.RecordEnvelope
	awaitIsolationCondition(t, ctx, description, func() bool {
		records, err := st.ListRecordsAfter(ctx, w.streamID, w.seq, 100)
		if err != nil {
			t.Fatalf("read isolation WAL after sequence %d: %v", w.seq, err)
		}
		for _, rec := range records {
			w.seq = rec.GetSeq()
			if match(rec) {
				found = rec
				return true
			}
		}
		return false
	})
	return found
}

type isolationDriver struct {
	id   string
	open func(context.Context, spi.OpenRequest) (spi.RuntimeSession, error)
}

func (d isolationDriver) ID() string   { return d.id }
func (isolationDriver) Source() string { return "test" }
func (isolationDriver) Family() pb.ProtocolFamily {
	return pb.ProtocolFamily_PROTOCOL_FAMILY_UNSPECIFIED
}

func (d isolationDriver) Probe(context.Context, pb.ProbeLevel) (*pb.RuntimeDescriptor, error) {
	return &pb.RuntimeDescriptor{RuntimeId: d.id, Installed: true}, nil
}

func (d isolationDriver) OpenSession(ctx context.Context, req spi.OpenRequest) (spi.RuntimeSession, error) {
	return d.open(ctx, req)
}

type isolationSession struct {
	events <-chan *pb.RecordEnvelope
}

func (s isolationSession) Events() <-chan *pb.RecordEnvelope { return s.events }
func (isolationSession) StreamID() string                    { return "" }
func (isolationSession) NativeSessionHandle() string         { return "" }
func (isolationSession) EffectiveCapabilities() *pb.RuntimeCapabilities {
	return &pb.RuntimeCapabilities{}
}
func (isolationSession) Abort(context.Context, string) error { return nil }
func (isolationSession) Close(context.Context, bool) pb.CleanupState {
	return pb.CleanupState_CLEANUP_STATE_CONFIRMED
}
func (isolationSession) Deliver(context.Context, string, *pb.ActorRef, *pb.DeliverInputCommand) (*pb.CommandResult, error) {
	return nil, errors.New("unexpected deliver in isolation session")
}
func (isolationSession) Withdraw(context.Context, string) error {
	return errors.New("unexpected withdraw in isolation session")
}
func (isolationSession) AnswerInteraction(context.Context, *pb.AnswerInteractionCommand) error {
	return errors.New("unexpected interaction in isolation session")
}

func isolationText(text string) *pb.RecordEnvelope {
	return &pb.RecordEnvelope{Payload: &pb.RecordEnvelope_SemanticEvent{SemanticEvent: &pb.SemanticEvent{
		Kind: pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA,
		Text: text,
	}}}
}
