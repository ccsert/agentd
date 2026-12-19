package core_test

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/store/sqlite"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type contextUsageDriver struct {
	id   string
	read func(context.Context, spi.RunUsageQuery) (*spi.ContextUsage, error)
}

func (d contextUsageDriver) ID() string              { return d.id }
func (d contextUsageDriver) Family() pb.ProtocolFamily { return pb.ProtocolFamily_PROTOCOL_FAMILY_UNSPECIFIED }
func (d contextUsageDriver) Source() string          { return "builtin" }
func (d contextUsageDriver) Probe(context.Context, pb.ProbeLevel) (*pb.RuntimeDescriptor, error) {
	return nil, nil
}
func (d contextUsageDriver) OpenSession(context.Context, spi.OpenRequest) (spi.RuntimeSession, error) {
	return nil, nil
}
func (d contextUsageDriver) ReadContextUsage(ctx context.Context, q spi.RunUsageQuery) (*spi.ContextUsage, error) {
	return d.read(ctx, q)
}

func seedRunWithUsage(t *testing.T, st *sqlite.Store, rec spi.RunRecord, usage *pb.UsageMetrics) {
	t.Helper()
	ctx := t.Context()
	if err := st.CreateEventStream(ctx, rec.StreamID, "", rec.RunID, rec.SessionID); err != nil {
		t.Fatalf("create stream: %v", err)
	}
	if err := st.UpsertRun(ctx, rec); err != nil {
		t.Fatalf("upsert run: %v", err)
	}
	if rec.CompletedAt == nil && usage == nil {
		return
	}
	observed := rec.UpdatedAt
	if rec.CompletedAt != nil {
		observed = *rec.CompletedAt
	}
	terminal := &pb.RecordEnvelope{
		RunId: rec.RunID, SessionId: rec.SessionID, StreamId: rec.StreamID, Seq: 1,
		ObservedAt: timestamppb.New(observed),
		Payload: &pb.RecordEnvelope_ControlEvent{ControlEvent: &pb.ControlEvent{
			Kind: pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL, RunState: rec.State, Usage: usage,
		}},
	}
	if err := st.AppendRecord(ctx, terminal); err != nil {
		t.Fatalf("append terminal: %v", err)
	}
}

func TestGetRunPopulatesContextUsageAndPreservesExisting(t *testing.T) {
	ctx := t.Context()
	st, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	calls := 0
	var lastQuery spi.RunUsageQuery
	reg := spi.NewRuntimeRegistry()
	reg.MustRegister(contextUsageDriver{
		id: "custom-rt",
		read: func(_ context.Context, q spi.RunUsageQuery) (*spi.ContextUsage, error) {
			calls++
			lastQuery = q
			return &spi.ContextUsage{UsedTokens: 14099, WindowTokens: 200000}, nil
		},
	})
	k := core.NewKernel(reg, nil, st, nil)

	workdir := t.TempDir()
	handle := "11111111-2222-4333-8444-555555555555"
	t0 := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)
	t1 := t0.Add(10 * time.Second)
	t2 := t0.Add(20 * time.Second)
	t3 := t0.Add(30 * time.Second)

	// Run 1: ended with prompt billing totals but no context occupancy.
	seedRunWithUsage(t, st, spi.RunRecord{
		RunID: "run-1", SessionID: "sess-1", RuntimeID: "custom-rt", StreamID: "stream-1",
		State: pb.RunState_RUN_STATE_SUCCEEDED, NativeSessionHandle: handle, Workdir: workdir,
		StartedAt: t0, UpdatedAt: t1, CompletedAt: &t1,
	}, &pb.UsageMetrics{
		Source: pb.UsageSource_USAGE_SOURCE_RUNTIME_REPORTED, Scope: pb.UsageScope_USAGE_SCOPE_CUMULATIVE,
		Complete: true, InputTokens: 500, OutputTokens: 100, ModelId: "m1",
	})

	resp1, err := k.GetRun(ctx, "run-1")
	if err != nil {
		t.Fatal(err)
	}
	u1 := resp1.GetUsage()
	if u1.GetContextUsedTokens() != 14099 || u1.GetContextWindowTokens() != 200000 ||
		u1.GetInputTokens() != 500 || u1.GetOutputTokens() != 100 || !u1.GetComplete() ||
		u1.GetScope() != pb.UsageScope_USAGE_SCOPE_CUMULATIVE || u1.GetModelId() != "m1" {
		t.Fatalf("unexpected merged usage: %v", u1)
	}
	if lastQuery.CompletedAt == nil || !lastQuery.CompletedAt.Equal(t1) || !lastQuery.StartedAt.Equal(t0) {
		t.Fatalf("unexpected query window: started=%v completed=%v", lastQuery.StartedAt, lastQuery.CompletedAt)
	}

	// Run 2: ended with no usage at all.
	seedRunWithUsage(t, st, spi.RunRecord{
		RunID: "run-2", SessionID: "sess-2", RuntimeID: "custom-rt", StreamID: "stream-2",
		State: pb.RunState_RUN_STATE_SUCCEEDED, NativeSessionHandle: handle, Workdir: workdir,
		StartedAt: t2, UpdatedAt: t3, CompletedAt: &t3,
	}, nil)

	resp2, err := k.GetRun(ctx, "run-2")
	if err != nil {
		t.Fatal(err)
	}
	u2 := resp2.GetUsage()
	if u2.GetContextUsedTokens() != 14099 || u2.GetContextWindowTokens() != 200000 ||
		u2.GetSource() != pb.UsageSource_USAGE_SOURCE_RUNTIME_REPORTED || u2.GetComplete() ||
		u2.GetScope() != pb.UsageScope_USAGE_SCOPE_UNSPECIFIED {
		t.Fatalf("unexpected fallback-only usage: %v", u2)
	}

	// Run 3: partial existing usage keeps existing ContextUsedTokens and only fills window.
	t4 := t0.Add(40 * time.Second)
	t5 := t0.Add(50 * time.Second)
	seedRunWithUsage(t, st, spi.RunRecord{
		RunID: "run-3", SessionID: "sess-1", RuntimeID: "custom-rt", StreamID: "stream-3",
		State: pb.RunState_RUN_STATE_SUCCEEDED, NativeSessionHandle: handle, Workdir: workdir,
		StartedAt: t4, UpdatedAt: t5, CompletedAt: &t5,
	}, &pb.UsageMetrics{
		Source: pb.UsageSource_USAGE_SOURCE_RUNTIME_REPORTED, ContextUsedTokens: 9999,
	})
	resp3, err := k.GetRun(ctx, "run-3")
	if err != nil {
		t.Fatal(err)
	}
	if resp3.GetUsage().GetContextUsedTokens() != 9999 || resp3.GetUsage().GetContextWindowTokens() != 200000 {
		t.Fatalf("existing used tokens overridden: %v", resp3.GetUsage())
	}

	// Run 4: full existing context usage skips ContextUsageReader completely.
	callsBefore := calls
	seedRunWithUsage(t, st, spi.RunRecord{
		RunID: "run-4", SessionID: "sess-1", RuntimeID: "custom-rt", StreamID: "stream-4",
		State: pb.RunState_RUN_STATE_SUCCEEDED, NativeSessionHandle: handle, Workdir: workdir,
		StartedAt: t5, UpdatedAt: t5, CompletedAt: &t5,
	}, &pb.UsageMetrics{
		ContextUsedTokens: 1234, ContextWindowTokens: 64000,
	})
	resp4, err := k.GetRun(ctx, "run-4")
	if err != nil {
		t.Fatal(err)
	}
	if calls != callsBefore || resp4.GetUsage().GetContextUsedTokens() != 1234 || resp4.GetUsage().GetContextWindowTokens() != 64000 {
		t.Fatalf("existing full usage was not preserved: calls=%d->%d usage=%v", callsBefore, calls, resp4.GetUsage())
	}

	// Run 5: terminal run without CompletedAt falls back to UpdatedAt.
	seedRunWithUsage(t, st, spi.RunRecord{
		RunID: "run-5", SessionID: "sess-1", RuntimeID: "custom-rt", StreamID: "stream-5",
		State: pb.RunState_RUN_STATE_FAILED, NativeSessionHandle: handle, Workdir: workdir,
		StartedAt: t0, UpdatedAt: t1,
	}, nil)
	if _, err := k.GetRun(ctx, "run-5"); err != nil {
		t.Fatal(err)
	}
	if calls != callsBefore+1 || lastQuery.CompletedAt == nil || !lastQuery.CompletedAt.Equal(t1) {
		t.Fatalf("expected UpdatedAt fallback %v, got calls=%d->%d completed=%v", t1, callsBefore, calls, lastQuery.CompletedAt)
	}

	// Metadata updates after completion must not widen the run window.
	if err := st.UpsertRunHybridMeta(ctx, spi.RunHybridMeta{
		RunID: "run-1", Origin: pb.RunOrigin_RUN_ORIGIN_LOCAL,
		CollaborationMode: pb.CollaborationMode_COLLABORATION_MODE_LOCAL_ONLY,
		LocalSyncMode:     pb.LocalSyncMode_LOCAL_SYNC_MODE_OFF,
		UpdatedAt:         t5,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := k.GetRun(ctx, "run-1"); err != nil {
		t.Fatal(err)
	}
	if lastQuery.CompletedAt == nil || !lastQuery.CompletedAt.Equal(t1) {
		t.Fatalf("metadata update widened window: got completed=%v want=%v", lastQuery.CompletedAt, t1)
	}

	// Non-active/unbounded runs must fail closed without calling ContextUsageReader.
	callsBefore = calls
	for _, rec := range []spi.RunRecord{
		{
			RunID: "run-orphan", SessionID: "sess-1", RuntimeID: "custom-rt", StreamID: "stream-orphan",
			State: pb.RunState_RUN_STATE_RUNNING, NativeSessionHandle: handle, Workdir: workdir,
			StartedAt: t0, UpdatedAt: t0,
		},
		{
			RunID: "run-reconciling", SessionID: "sess-1", RuntimeID: "custom-rt", StreamID: "stream-reconciling",
			State: pb.RunState_RUN_STATE_UNKNOWN_RECONCILING, NativeSessionHandle: handle, Workdir: workdir,
			StartedAt: t0, UpdatedAt: t1,
		},
		{
			RunID: "run-inverted-window", SessionID: "sess-1", RuntimeID: "custom-rt", StreamID: "stream-inverted",
			State: pb.RunState_RUN_STATE_SUCCEEDED, NativeSessionHandle: handle, Workdir: workdir,
			StartedAt: t1, UpdatedAt: t0, CompletedAt: &t0,
		},
	} {
		seedRunWithUsage(t, st, rec, nil)
		resp, err := k.GetRun(ctx, rec.RunID)
		if err != nil {
			t.Fatalf("%s: %v", rec.RunID, err)
		}
		if resp.GetUsage() != nil {
			t.Fatalf("%s: expected nil usage, got %v", rec.RunID, resp.GetUsage())
		}
	}
	if calls != callsBefore {
		t.Fatalf("unbounded/orphaned runs should skip ContextUsageReader: calls=%d->%d", callsBefore, calls)
	}
}
