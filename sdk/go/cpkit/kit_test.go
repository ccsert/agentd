package cpkit

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	waiting   = pb.RunState_RUN_STATE_WAITING_INTERACTION
	running   = pb.RunState_RUN_STATE_RUNNING
	succeeded = pb.RunState_RUN_STATE_SUCCEEDED
	requested = pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED
	resolved  = pb.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_RESOLVED
	terminal  = pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL
)

func testKit(t *testing.T) (*Kit, agentdv1connect.ControlPlaneServiceClient) {
	t.Helper()
	k, err := New(Config{Authorize: func(_ context.Context, id, header string) bool {
		return header == "Bearer test-"+id
	}})
	if err != nil {
		t.Fatal(err)
	}
	path, handler := k.Handler()
	mux := http.NewServeMux()
	mux.Handle(path, handler)
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	return k, agentdv1connect.NewControlPlaneServiceClient(server.Client(), server.URL)
}

func request[T any](id string, v *T) *connect.Request[T] {
	req := connect.NewRequest(v)
	req.Header().Set("Authorization", "Bearer test-"+id)
	return req
}

func must[T any](t *testing.T, v *connect.Response[T], err error) *T {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
	return v.Msg
}

func register(t *testing.T, ctx context.Context, client agentdv1connect.ControlPlaneServiceClient, id string) {
	t.Helper()
	req := &pb.RegisterMachineRequest{Machine: &pb.MachineDescriptor{
		MachineId: id, MaxConcurrentRuns: 1, Runtimes: []*pb.RuntimeDescriptor{{RuntimeId: "fixture", Installed: true}},
	}}
	result, err := client.RegisterMachine(ctx, request(id, req))
	caps := must(t, result, err).GetServerCapabilities()
	if !slices.Contains(caps, "poll_only") {
		t.Fatal("polling was not negotiated")
	}
	if !slices.Contains(caps, "sync_capability_bundle") {
		t.Fatalf("sync_capability_bundle was not negotiated: %v", caps)
	}
	if slices.Contains(caps, "heartbeat_only") {
		t.Fatalf("heartbeat_only unexpectedly advertised for normal registration: %v", caps)
	}
}

func claim(t *testing.T, ctx context.Context, client agentdv1connect.ControlPlaneServiceClient, id string, held ...string) *pb.ClaimRunsResponse {
	t.Helper()
	resp, err := client.ClaimRuns(ctx, request(id, &pb.ClaimRunsRequest{MachineId: id, MaxClaims: 1, HeldRunIds: held}))
	return must(t, resp, err)
}

func record(seq uint64, kind pb.ControlEventKind, id string) *pb.RecordEnvelope {
	return &pb.RecordEnvelope{RunId: "run", StreamId: "wal", Seq: seq, Payload: &pb.RecordEnvelope_ControlEvent{
		ControlEvent: &pb.ControlEvent{Kind: kind, Interaction: &pb.InteractionRequest{RequestId: id}},
	}}
}

func TestPollingRunLifecycle(t *testing.T) {
	k, client := testKit(t)
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	register(t, ctx, client, "first")
	register(t, ctx, client, "second")

	spec := &pb.RunSpec{RunId: "run", RuntimeId: "fixture"}
	for range 2 {
		if id, err := k.StartRun(spec, "first"); id != "run" || err != nil {
			t.Fatalf("start %q: %v", id, err)
		}
	}
	if got := claim(t, ctx, client, "second"); len(got.GetRuns()) != 0 {
		t.Fatalf("wrong machine claimed Run: %v", got)
	}
	cl := claim(t, ctx, client, "first").GetRuns()
	if len(cl) != 1 || cl[0].GetSpec().GetSessionId() != "run" {
		t.Fatalf("unexpected claim: %v", cl)
	}
	epoch := cl[0].GetLease().GetLeaseEpoch()
	if got := claim(t, ctx, client, "first", "run", "stale"); !slices.Equal(got.GetReleaseRunIds(), []string{"stale"}) || len(got.GetRuns()) != 0 {
		t.Fatalf("unexpected held lease reconciliation: %v", got)
	}
	push := func(id string, epoch int64, frames ...*pb.RecordEnvelope) *pb.PushEventsResponse {
		t.Helper()
		resp, err := client.PushEvents(ctx, request(id, &pb.PushEventsRequest{
			MachineId: id, RunId: "run", StreamId: "wal", LeaseEpoch: epoch, Records: frames,
		}))
		return must(t, resp, err)
	}
	if !push("first", epoch-1, record(1, requested, "old")).GetFenced() ||
		!push("second", epoch, record(1, requested, "wrong")).GetFenced() {
		t.Fatal("stale or foreign WAL accepted")
	}
	if ack := push("first", epoch, record(2, requested, "two")).GetAckedSeq(); ack != 0 {
		t.Fatalf("ack crossed a gap: %d", ack)
	}
	if ack := push("first", epoch, record(1, requested, "one"), record(2, resolved, "fake duplicate")).GetAckedSeq(); ack != 2 {
		t.Fatalf("ack did not advance contiguous sequence: %d", ack)
	}
	checkRun(t, k, waiting, 2)

	actor := &pb.ActorRef{ActorId: "operator"}
	answer := &pb.AnswerInteractionCommand{RequestId: "one", Approved: true}
	answerResult := make(chan error, 1)
	go func() {
		res, err := k.AnswerInteraction(ctx, "run", "answer-1", actor, answer)
		if err == nil && !res.GetAccepted() {
			err = errors.New("answer receipt was rejected")
		}
		answerResult <- err
	}()
	poll := &pb.PollCommandsRequest{MachineId: "first", ActiveRunIds: []string{"run"}, WaitSeconds: 1}
	polled, err := client.PollCommands(ctx, request("first", poll))
	cmds := must(t, polled, err).GetCommands()
	if len(cmds) != 1 || cmds[0].GetCommandId() != "answer-1" || cmds[0].GetAnswerInteraction().GetRequestId() != "one" {
		t.Fatalf("unexpected command: %v", cmds)
	}
	ack := &pb.AckCommandRequest{MachineId: "first", LeaseEpoch: epoch - 1,
		Result: &pb.CommandResult{RunId: "run", CommandId: "answer-1", Accepted: true}}
	stale, err := client.AckCommand(ctx, request("first", ack))
	if !must(t, stale, err).GetFenced() {
		t.Fatal("stale command ack accepted")
	}
	ack.LeaseEpoch = 0 // Polling daemon does not send this optional field.
	accepted, err := client.AckCommand(ctx, request("first", ack))
	if !must(t, accepted, err).GetAccepted() {
		t.Fatal("command not acknowledged")
	}
	if err := <-answerResult; err != nil {
		t.Fatal(err)
	}
	duplicate, err := client.AckCommand(ctx, request("first", ack))
	if !must(t, duplicate, err).GetDuplicate() {
		t.Fatal("duplicate result was not recognized")
	}
	if got, err := k.AnswerInteraction(ctx, "run", "answer-1", actor, answer); err != nil || !got.GetAccepted() {
		t.Fatalf("retry did not recover ack: %v, %v", got, err)
	}
	push("first", epoch, record(3, resolved, "one"), record(4, resolved, "unmatched"))
	checkRun(t, k, waiting, 1)
	push("first", epoch, record(5, resolved, "two"))
	checkRun(t, k, running, 0)

	at := timestamppb.Now()
	done, err := client.CompleteRun(ctx, request("first", &pb.CompleteRunRequest{
		MachineId: "first", RunId: "run", LeaseEpoch: epoch, TerminalState: succeeded, CompletedAt: at,
	}))
	if !must(t, done, err).GetAccepted() {
		t.Fatal("completion not accepted")
	}
	checkRun(t, k, succeeded, 0)
	nested := record(7, terminal, "")
	nested.AgentPath = []string{"child"}
	nested.ObservedAt, nested.GetControlEvent().RunState = at, succeeded
	last := record(8, terminal, "")
	last.ObservedAt, last.GetControlEvent().RunState = at, succeeded
	if ack := push("first", epoch, nested).GetAckedSeq(); ack != 5 {
		t.Fatalf("premature terminal ack: %d", ack)
	}
	push("first", epoch, record(6, requested, "late"))
	snapshot, err := k.GetRun("run")
	if err != nil || snapshot.Completion == nil || snapshot.CompletionReady {
		t.Fatalf("receipt and child terminal must wait for root WAL: %+v %v", snapshot, err)
	}
	push("first", epoch, last)
	if snapshot, err = k.GetRun("run"); err != nil || !snapshot.CompletionReady {
		t.Fatalf("root WAL did not release completion: %+v %v", snapshot, err)
	}
	checkRun(t, k, succeeded, 0)

	var seq []uint64
	var interactions int
	var completed bool
	err = k.WatchRun(ctx, "run", Callbacks{
		OnRecord: func(r *pb.RecordEnvelope) error {
			seq = append(seq, r.GetSeq())
			r.Seq = 0 // Callbacks cannot mutate the journal.
			return nil
		},
		OnInteraction: func(r *pb.RecordEnvelope) error {
			interactions++
			_, err := k.GetRun(r.GetRunId()) // Callback runs outside the lock.
			return err
		},
		OnComplete: func(c *pb.CompleteRunRequest) error {
			completed = c.GetTerminalState() == succeeded
			return nil
		},
	})
	if err != nil || interactions != 6 || !completed || !slices.Equal(seq, []uint64{1, 2, 3, 4, 5, 6, 7, 8}) {
		t.Fatalf("watch records=%v interactions=%d completed=%t error=%v", seq, interactions, completed, err)
	}
}

func checkRun(t *testing.T, kit *Kit, state pb.RunState, pending int) {
	t.Helper()
	r, err := kit.GetRun("run")
	if err != nil || r.State != state || len(r.Pending) != pending {
		t.Fatalf("run = %+v error=%v, want %s with %d pending", r, err, state, pending)
	}
}

func TestMachinesBundlesAndLeaseExpiry(t *testing.T) {
	if _, err := New(Config{}); err == nil {
		t.Fatal("unauthenticated kit was allowed")
	}
	k, client := testKit(t)
	ctx := t.Context()
	if _, err := client.RegisterMachine(ctx, request("wrong", &pb.RegisterMachineRequest{Machine: &pb.MachineDescriptor{MachineId: "first"}})); connect.CodeOf(err) != connect.CodeUnauthenticated {
		t.Fatalf("wrong token error: %v", err)
	}
	register(t, ctx, client, "first")
	if err := k.SetBundle("", &pb.CapabilityBundle{BundleVersion: "baseline"}); err != nil {
		t.Fatal(err)
	}
	if err := k.SetBundle("first", &pb.CapabilityBundle{BundleVersion: "locked", McpServers: []*pb.McpServerSpec{{Name: "tool", Locked: true}}}); err != nil {
		t.Fatal(err)
	}
	hb, err := client.Heartbeat(ctx, request("first", &pb.HeartbeatRequest{MachineId: "first", CapabilityBundleVersion: "older"}))
	if must(t, hb, err).GetCapabilityBundleVersion() != "locked" {
		t.Fatal("heartbeat did not advertise override")
	}
	bundle, err := client.SyncCapabilityBundle(ctx, request("first", &pb.SyncCapabilityBundleRequest{MachineId: "first", CurrentVersion: "older"}))
	if got := must(t, bundle, err); !got.GetChanged() || !got.GetBundle().GetMcpServers()[0].GetLocked() {
		t.Fatalf("bundle = %v", got)
	}
	if machine, ok := k.Machine("first"); !ok || machine.BundleVersion != "older" {
		t.Fatalf("machine = %+v", machine)
	}
	if _, err := k.StartRun(&pb.RunSpec{RunId: "run", RuntimeId: "fixture"}, ""); err != nil {
		t.Fatal(err)
	}
	epoch := claim(t, ctx, client, "first").GetRuns()[0].GetLease().GetLeaseEpoch()
	renew := &pb.RenewLeaseRequest{MachineId: "first", RunId: "run", LeaseEpoch: epoch}
	renewed, err := client.RenewLease(ctx, request("first", renew))
	if got := must(t, renewed, err); got.GetFenced() || got.GetLease().GetLeaseEpoch() != epoch {
		t.Fatalf("renewed = %v", got)
	}
	k.mu.Lock()
	k.runs["run"].expires = time.Now().Add(-time.Second)
	k.mu.Unlock()
	if got := claim(t, ctx, client, "first", "run"); !slices.Equal(got.GetReleaseRunIds(), []string{"run"}) {
		t.Fatalf("expired run not released: %v", got)
	}
	checkRun(t, k, pb.RunState_RUN_STATE_FAILED, 0)
	if _, err := k.StartRun(&pb.RunSpec{RunId: "queued", RuntimeId: "fixture"}, ""); err != nil {
		t.Fatal(err)
	}
	if got, err := k.CancelRun(ctx, "queued", "cancel-id", nil, "operator", false); err != nil || !got.GetAccepted() {
		t.Fatalf("queued cancellation = %v, %v", got, err)
	}
	if got := claim(t, ctx, client, "first"); len(got.GetRuns()) != 0 {
		t.Fatalf("cancelled run offered: %v", got)
	}
}

func TestDeliverInputAndReadRunEvents(t *testing.T) {
	k, client := testKit(t)
	ctx := t.Context()
	register(t, ctx, client, "worker")
	if _, err := k.StartRun(&pb.RunSpec{RunId: "run-1", RuntimeId: "fixture", Model: "gpt-6.1-terra"}, "worker"); err != nil {
		t.Fatal(err)
	}
	epoch := claim(t, ctx, client, "worker").GetRuns()[0].GetLease().GetLeaseEpoch()

	// Empty input is rejected.
	if _, err := k.DeliverInput(ctx, "run-1", "cmd-empty", nil, &pb.DeliverInputCommand{Content: "   "}); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("expected invalid argument for empty content, got %v", err)
	}

	// Push 3 contiguous events and verify incremental cursor pagination.
	var records []*pb.RecordEnvelope
	for seq := uint64(1); seq <= 3; seq++ {
		records = append(records, &pb.RecordEnvelope{
			StreamId: "s-1", RunId: "run-1", Seq: seq,
			Payload: &pb.RecordEnvelope_SemanticEvent{SemanticEvent: &pb.SemanticEvent{
				Kind: pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA,
				Text: "chunk",
			}},
		})
	}
	if _, err := client.PushEvents(ctx, request("worker", &pb.PushEventsRequest{
		MachineId: "worker", RunId: "run-1", LeaseEpoch: epoch, StreamId: "s-1", Records: records,
	})); err != nil {
		t.Fatal(err)
	}
	page1, next1, snap, err := k.ReadRunEvents("run-1", 0, 2)
	if err != nil || len(page1) != 2 || next1 != 2 || snap.RuntimeID != "fixture" || snap.Model != "gpt-6.1-terra" {
		t.Fatalf("page1 unexpected: len=%d next=%d snap=%+v err=%v", len(page1), next1, snap, err)
	}
	page2, next2, _, err := k.ReadRunEvents("run-1", next1, 2)
	if err != nil || len(page2) != 1 || next2 != 3 {
		t.Fatalf("page2 unexpected: len=%d next=%d err=%v", len(page2), next2, err)
	}
	page3, next3, _, err := k.ReadRunEvents("run-1", next2+5, 10)
	if err != nil || len(page3) != 0 || next3 != 3 {
		t.Fatalf("page3 unexpected: len=%d next=%d err=%v", len(page3), next3, err)
	}

	// DeliverInput -> PollCommands -> AckCommand -> receipt.
	doneCh := make(chan struct {
		res *pb.CommandResult
		err error
	}, 1)
	go func() {
		res, err := k.DeliverInput(ctx, "run-1", "cmd-steer-1", &pb.ActorRef{ActorId: "alice", Kind: "human"}, &pb.DeliverInputCommand{
			InputId: "cmd-steer-1", Content: "focus on tests", Mode: pb.DeliveryMode_DELIVERY_MODE_NOW,
		})
		doneCh <- struct {
			res *pb.CommandResult
			err error
		}{res, err}
	}()
	polled, err := client.PollCommands(ctx, request("worker", &pb.PollCommandsRequest{
		MachineId: "worker", ActiveRunIds: []string{"run-1"}, WaitSeconds: 2,
	}))
	if err != nil || len(polled.Msg.GetCommands()) != 1 || polled.Msg.GetCommands()[0].GetDeliverInput().GetContent() != "focus on tests" {
		t.Fatalf("unexpected polled commands: %+v err=%v", polled, err)
	}
	if _, err := client.AckCommand(ctx, request("worker", &pb.AckCommandRequest{
		MachineId: "worker", LeaseEpoch: epoch,
		Result: &pb.CommandResult{RunId: "run-1", CommandId: "cmd-steer-1", Accepted: true, DeliveryStatus: pb.DeliveryStatus_DELIVERY_STATUS_INJECTED},
	})); err != nil {
		t.Fatal(err)
	}
	got := <-doneCh
	if got.err != nil || !got.res.GetAccepted() || got.res.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_INJECTED {
		t.Fatalf("unexpected DeliverInput receipt: %+v err=%v", got.res, got.err)
	}
}

func TestClaimRunsDoesNotFenceOwnCompletedRun(t *testing.T) {
	k, client := testKit(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	register(t, ctx, client, "worker")
	register(t, ctx, client, "other")

	if _, err := k.StartRun(&pb.RunSpec{RunId: "run-done", RuntimeId: "fixture"}, "worker"); err != nil {
		t.Fatal(err)
	}
	cl := claim(t, ctx, client, "worker").GetRuns()
	if len(cl) != 1 {
		t.Fatalf("expected 1 claim, got %d", len(cl))
	}
	epoch := cl[0].GetLease().GetLeaseEpoch()
	comp, err := client.CompleteRun(ctx, request("worker", &pb.CompleteRunRequest{
		MachineId: "worker", RunId: "run-done", LeaseEpoch: epoch,
		TerminalState: succeeded, CompletedAt: timestamppb.Now(),
	}))
	if err != nil || !comp.Msg.GetAccepted() {
		t.Fatalf("complete failed: %+v err=%v", comp, err)
	}
	// Same worker reconciling its own just-completed run must NOT be fenced.
	if got := claim(t, ctx, client, "worker", "run-done", "unknown"); !slices.Equal(got.GetReleaseRunIds(), []string{"unknown"}) {
		t.Fatalf("expected only unknown released for owning worker, got %v", got.GetReleaseRunIds())
	}
	// A different machine claiming to hold the run must still be told to release it.
	if got := claim(t, ctx, client, "other", "run-done"); !slices.Equal(got.GetReleaseRunIds(), []string{"run-done"}) {
		t.Fatalf("expected other machine released, got %v", got.GetReleaseRunIds())
	}
}

func TestAbortTurnAndWaitRunEvents(t *testing.T) {
	k, client := testKit(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	register(t, ctx, client, "worker")
	if _, err := k.StartRun(&pb.RunSpec{RunId: "chat-1", RuntimeId: "fixture"}, "worker"); err != nil {
		t.Fatal(err)
	}
	epoch := claim(t, ctx, client, "worker").GetRuns()[0].GetLease().GetLeaseEpoch()

	// WaitRunEvents returns empty on deadline expiry without error.
	shortCtx, shortCancel := context.WithTimeout(ctx, 40*time.Millisecond)
	defer shortCancel()
	if evs, next, _, err := k.WaitRunEvents(shortCtx, "chat-1", 0, 10); err != nil || len(evs) != 0 || next != 0 {
		t.Fatalf("expected empty timeout return: len=%d next=%d err=%v", len(evs), next, err)
	}

	// WaitRunEvents wakes immediately when PushEvents arrives.
	waitCh := make(chan struct {
		count int
		next  int
		err   error
	}, 1)
	go func() {
		evs, next, _, err := k.WaitRunEvents(ctx, "chat-1", 0, 10)
		waitCh <- struct {
			count int
			next  int
			err   error
		}{len(evs), next, err}
	}()
	time.Sleep(20 * time.Millisecond)
	rec := record(1, requested, "hello")
	rec.RunId, rec.StreamId = "chat-1", "wal-1"
	if _, err := client.PushEvents(ctx, request("worker", &pb.PushEventsRequest{
		MachineId: "worker", RunId: "chat-1", StreamId: "wal-1", LeaseEpoch: epoch,
		Records: []*pb.RecordEnvelope{rec},
	})); err != nil {
		t.Fatal(err)
	}
	w := <-waitCh
	if w.err != nil || w.count != 1 || w.next != 1 {
		t.Fatalf("WaitRunEvents unexpected: %+v", w)
	}

	// AbortTurn dispatches via PollCommands and resolves on AckCommand.
	abortCh := make(chan error, 1)
	go func() {
		res, err := k.AbortTurn(ctx, "chat-1", "cmd-abort-1", &pb.ActorRef{ActorId: "lead", Kind: "human"}, "stop")
		if err == nil && !res.GetAccepted() {
			err = errors.New("abort not accepted")
		}
		abortCh <- err
	}()
	polled, err := client.PollCommands(ctx, request("worker", &pb.PollCommandsRequest{
		MachineId: "worker", ActiveRunIds: []string{"chat-1"}, WaitSeconds: 2,
	}))
	if err != nil || len(polled.Msg.GetCommands()) != 1 || polled.Msg.GetCommands()[0].GetAbort().GetReason() != "stop" {
		t.Fatalf("unexpected polled abort command: %+v err=%v", polled, err)
	}
	if _, err := client.AckCommand(ctx, request("worker", &pb.AckCommandRequest{
		MachineId: "worker", LeaseEpoch: epoch,
		Result: &pb.CommandResult{RunId: "chat-1", CommandId: "cmd-abort-1", Accepted: true},
	})); err != nil {
		t.Fatal(err)
	}
	if err := <-abortCh; err != nil {
		t.Fatalf("AbortTurn failed: %v", err)
	}
}

func TestWithdrawInputAndCompactSession(t *testing.T) {
	k, client := testKit(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	register(t, ctx, client, "worker")
	if _, err := k.StartRun(&pb.RunSpec{RunId: "chat-2", RuntimeId: "fixture"}, "worker"); err != nil {
		t.Fatal(err)
	}
	epoch := claim(t, ctx, client, "worker").GetRuns()[0].GetLease().GetLeaseEpoch()
	actor := &pb.ActorRef{ActorId: "lead", Kind: "human"}

	if _, err := k.WithdrawInput(ctx, "chat-2", "cmd-w-empty", actor, "  "); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("expected invalid argument for empty input_id, got %v", err)
	}

	// WithdrawInput
	wCh := make(chan error, 1)
	go func() {
		res, err := k.WithdrawInput(ctx, "chat-2", "cmd-withdraw-1", actor, "in-42")
		if err == nil && !res.GetAccepted() {
			err = errors.New("withdraw not accepted")
		}
		wCh <- err
	}()
	polled, err := client.PollCommands(ctx, request("worker", &pb.PollCommandsRequest{
		MachineId: "worker", ActiveRunIds: []string{"chat-2"}, WaitSeconds: 2,
	}))
	if err != nil || len(polled.Msg.GetCommands()) != 1 || polled.Msg.GetCommands()[0].GetWithdraw().GetInputId() != "in-42" {
		t.Fatalf("unexpected polled withdraw command: %+v err=%v", polled, err)
	}
	if _, err := client.AckCommand(ctx, request("worker", &pb.AckCommandRequest{
		MachineId: "worker", LeaseEpoch: epoch,
		Result: &pb.CommandResult{RunId: "chat-2", CommandId: "cmd-withdraw-1", Accepted: true},
	})); err != nil {
		t.Fatal(err)
	}
	if err := <-wCh; err != nil {
		t.Fatalf("WithdrawInput failed: %v", err)
	}

	// CompactSession
	cCh := make(chan error, 1)
	go func() {
		res, err := k.CompactSession(ctx, "chat-2", "cmd-compact-1", actor, "keep decisions")
		if err == nil && !res.GetAccepted() {
			err = errors.New("compact not accepted")
		}
		cCh <- err
	}()
	polled, err = client.PollCommands(ctx, request("worker", &pb.PollCommandsRequest{
		MachineId: "worker", ActiveRunIds: []string{"chat-2"}, WaitSeconds: 2,
	}))
	if err != nil || len(polled.Msg.GetCommands()) != 1 || polled.Msg.GetCommands()[0].GetCompact().GetInstructions() != "keep decisions" {
		t.Fatalf("unexpected polled compact command: %+v err=%v", polled, err)
	}
	if _, err := client.AckCommand(ctx, request("worker", &pb.AckCommandRequest{
		MachineId: "worker", LeaseEpoch: epoch,
		Result: &pb.CommandResult{RunId: "chat-2", CommandId: "cmd-compact-1", Accepted: true},
	})); err != nil {
		t.Fatal(err)
	}
	if err := <-cCh; err != nil {
		t.Fatalf("CompactSession failed: %v", err)
	}
}

func TestHeartbeatUpdatesStateAndPreservesMetadata(t *testing.T) {
	k, client := testKit(t)
	ctx := t.Context()
	regDesc := &pb.MachineDescriptor{
		MachineId:         "node-1",
		ProfileName:       "work",
		Hostname:          "mac-studio",
		Os:                "darwin",
		Arch:              "arm64",
		AgentdVersion:     "1.2.3",
		TrustTier:         pb.TrustTier_TRUST_TIER_SHARED_ISOLATED,
		MaxConcurrentRuns: 4,
		HeartbeatOnly:     true,
		Labels:            map[string]string{"env": "dev", "tier": "cpu"},
		Runtimes: []*pb.RuntimeDescriptor{{
			RuntimeId: "fixture",
			Installed: true,
			Version:   "0.9.0",
			AuthState: pb.RuntimeAuthState_RUNTIME_AUTH_STATE_UNKNOWN,
		}},
	}
	regResp, err := client.RegisterMachine(ctx, request("node-1", &pb.RegisterMachineRequest{Machine: regDesc}))
	regCaps := must(t, regResp, err).GetServerCapabilities()
	if !slices.Contains(regCaps, "sync_capability_bundle") || !slices.Contains(regCaps, "heartbeat_only") {
		t.Fatalf("heartbeat-only registration missing expected capabilities: %v", regCaps)
	}

	assertMetadata := func(m Machine) {
		t.Helper()
		d := m.Descriptor
		if d.GetMachineId() != "node-1" || d.GetProfileName() != "work" || d.GetHostname() != "mac-studio" ||
			d.GetOs() != "darwin" || d.GetArch() != "arm64" || d.GetAgentdVersion() != "1.2.3" ||
			d.GetTrustTier() != pb.TrustTier_TRUST_TIER_SHARED_ISOLATED || d.GetMaxConcurrentRuns() != 4 ||
			!d.GetHeartbeatOnly() {
			t.Fatalf("descriptor metadata lost: %+v", d)
		}
	}

	// Minimal heartbeat updates active_run_count and bundle without wiping runtimes or labels.
	if _, err := client.Heartbeat(ctx, request("node-1", &pb.HeartbeatRequest{
		MachineId:               "node-1",
		ActiveRunCount:          3,
		CapabilityBundleVersion: "b1",
	})); err != nil {
		t.Fatal(err)
	}
	m, ok := k.Machine("node-1")
	if !ok || m.ActiveRunCount != 3 || m.BundleVersion != "b1" {
		t.Fatalf("unexpected machine after minimal heartbeat: %+v ok=%t", m, ok)
	}
	assertMetadata(m)
	if m.Descriptor.GetLabels()["env"] != "dev" || m.Descriptor.GetLabels()["tier"] != "cpu" || len(m.Descriptor.GetRuntimes()) != 1 {
		t.Fatalf("minimal heartbeat cleared labels or runtimes: %+v", m.Descriptor)
	}

	// Updated heartbeat replaces runtimes (models, auth state, version) and labels, preserving descriptor metadata.
	updatedRuntimes := []*pb.RuntimeDescriptor{{
		RuntimeId:    "fixture",
		Installed:    true,
		Version:      "1.0.0",
		AuthState:    pb.RuntimeAuthState_RUNTIME_AUTH_STATE_AUTHENTICATED,
		DefaultModel: "m-2",
		Models: []*pb.ModelDescriptor{
			{Id: "m-1", DisplayName: "Model 1"},
			{Id: "m-2", DisplayName: "Model 2", IsDefault: true},
		},
	}}
	if _, err := client.Heartbeat(ctx, request("node-1", &pb.HeartbeatRequest{
		MachineId:      "node-1",
		ActiveRunCount: 2,
		Labels:         map[string]string{"env": "prod", "region": "ap-east"},
		Runtimes:       updatedRuntimes,
	})); err != nil {
		t.Fatal(err)
	}
	m, ok = k.Machine("node-1")
	if !ok || m.ActiveRunCount != 2 {
		t.Fatalf("unexpected active run count: %+v ok=%t", m, ok)
	}
	assertMetadata(m)
	if got := m.Descriptor.GetLabels(); len(got) != 2 || got["env"] != "prod" || got["region"] != "ap-east" {
		t.Fatalf("labels not updated: %v", got)
	}
	rts := m.Descriptor.GetRuntimes()
	if len(rts) != 1 || rts[0].GetVersion() != "1.0.0" ||
		rts[0].GetAuthState() != pb.RuntimeAuthState_RUNTIME_AUTH_STATE_AUTHENTICATED ||
		rts[0].GetDefaultModel() != "m-2" || len(rts[0].GetModels()) != 2 {
		t.Fatalf("runtimes not updated: %+v", rts)
	}

	// Mutating returned snapshot does not corrupt kit state.
	m.Descriptor.Labels["env"] = "corrupted"
	m.Descriptor.Runtimes[0].Version = "corrupted"

	// Dropping active_run_count back to 0 updates cleanly; negative clamps to 0.
	if _, err := client.Heartbeat(ctx, request("node-1", &pb.HeartbeatRequest{
		MachineId:      "node-1",
		ActiveRunCount: 0,
	})); err != nil {
		t.Fatal(err)
	}
	m, _ = k.Machine("node-1")
	if m.ActiveRunCount != 0 || m.Descriptor.GetLabels()["env"] != "prod" || m.Descriptor.GetRuntimes()[0].GetVersion() != "1.0.0" {
		t.Fatalf("unexpected state after zero heartbeat: %+v", m)
	}

	// Identical heartbeat does not trigger spurious waiters wakeup.
	k.mu.Lock()
	ch := k.changed
	k.mu.Unlock()
	if _, err := client.Heartbeat(ctx, request("node-1", &pb.HeartbeatRequest{
		MachineId:      "node-1",
		ActiveRunCount: -1,
		Labels:         map[string]string{"env": "prod", "region": "ap-east"},
		Runtimes:       updatedRuntimes,
	})); err != nil {
		t.Fatal(err)
	}
	select {
	case <-ch:
		t.Fatal("identical heartbeat unexpectedly signaled changed channel")
	default:
	}
	if m, _ = k.Machine("node-1"); m.ActiveRunCount != 0 {
		t.Fatalf("negative active_run_count was not clamped to 0: %d", m.ActiveRunCount)
	}
}

func TestHeartbeatWakesClaimRunsForNewRuntime(t *testing.T) {
	k, client := testKit(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if _, err := client.RegisterMachine(ctx, request("worker", &pb.RegisterMachineRequest{
		Machine: &pb.MachineDescriptor{
			MachineId:         "worker",
			MaxConcurrentRuns: 1,
			Runtimes:          []*pb.RuntimeDescriptor{{RuntimeId: "other", Installed: true}},
		},
	})); err != nil {
		t.Fatal(err)
	}
	if _, err := k.StartRun(&pb.RunSpec{RunId: "r-new-rt", RuntimeId: "fixture"}, "worker"); err != nil {
		t.Fatal(err)
	}
	claimedCh := make(chan *pb.ClaimRunsResponse, 1)
	go func() {
		resp, err := client.ClaimRuns(ctx, request("worker", &pb.ClaimRunsRequest{
			MachineId: "worker", MaxClaims: 1, WaitSeconds: 3,
		}))
		if err == nil {
			claimedCh <- resp.Msg
		}
	}()
	time.Sleep(30 * time.Millisecond)
	if _, err := client.Heartbeat(ctx, request("worker", &pb.HeartbeatRequest{
		MachineId: "worker",
		Runtimes: []*pb.RuntimeDescriptor{
			{RuntimeId: "other", Installed: true},
			{RuntimeId: "fixture", Installed: true, Version: "2.0.0"},
		},
	})); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-claimedCh:
		if len(got.GetRuns()) != 1 || got.GetRuns()[0].GetSpec().GetRunId() != "r-new-rt" {
			t.Fatalf("unexpected claim: %+v", got)
		}
	case <-ctx.Done():
		t.Fatal("ClaimRuns did not wake after Heartbeat added compatible runtime")
	}
}

func TestConcurrentPushEventsAndCompleteRun(t *testing.T) {
	const iterations = 20
	for i := range iterations {
		k, client := testKit(t)
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		register(t, ctx, client, "worker")
		runID := "race-run"
		if _, err := k.StartRun(&pb.RunSpec{RunId: runID, RuntimeId: "fixture"}, "worker"); err != nil {
			t.Fatal(err)
		}
		epoch := claim(t, ctx, client, "worker").GetRuns()[0].GetLease().GetLeaseEpoch()
		completedAt := timestamppb.Now()
		const total = uint64(40)

		var watchSeq []uint64
		var watchDone bool
		watchErr := make(chan error, 1)
		go func() {
			watchErr <- k.WatchRun(ctx, runID, Callbacks{
				OnRecord: func(r *pb.RecordEnvelope) error {
					watchSeq = append(watchSeq, r.GetSeq())
					return nil
				},
				OnComplete: func(c *pb.CompleteRunRequest) error {
					watchDone = c.GetTerminalState() == succeeded
					return nil
				},
			})
		}()

		var wg sync.WaitGroup
		wg.Add(3)
		// PushEvents goroutine: sends contiguous events ending with root RUN_TERMINAL.
		go func() {
			defer wg.Done()
			for seq := uint64(1); seq <= total; seq++ {
				var rec *pb.RecordEnvelope
				if seq == total {
					rec = record(seq, terminal, "")
					rec.ObservedAt = completedAt
					rec.GetControlEvent().RunState = succeeded
				} else {
					rec = record(seq, requested, "req")
				}
				rec.RunId, rec.StreamId = runID, "wal"
				resp, err := client.PushEvents(ctx, request("worker", &pb.PushEventsRequest{
					MachineId: "worker", RunId: runID, StreamId: "wal", LeaseEpoch: epoch,
					Records: []*pb.RecordEnvelope{rec},
				}))
				if err != nil || resp.Msg.GetFenced() || resp.Msg.GetAckedSeq() != seq {
					t.Errorf("iter %d seq %d PushEvents = %+v err=%v", i, seq, resp, err)
					return
				}
			}
		}()
		// CompleteRun goroutine racing with PushEvents.
		go func() {
			defer wg.Done()
			if i%2 == 0 {
				time.Sleep(time.Millisecond)
			}
			resp, err := client.CompleteRun(ctx, request("worker", &pb.CompleteRunRequest{
				MachineId: "worker", RunId: runID, LeaseEpoch: epoch,
				TerminalState: succeeded, CompletedAt: completedAt,
			}))
			if err != nil || !resp.Msg.GetAccepted() || resp.Msg.GetFenced() {
				t.Errorf("iter %d CompleteRun = %+v err=%v", i, resp, err)
			}
		}()
		// Concurrent reader exercising GetRun & ReadRunEvents snapshots.
		go func() {
			defer wg.Done()
			for range 25 {
				if _, err := k.GetRun(runID); err != nil {
					t.Errorf("iter %d GetRun err=%v", i, err)
					return
				}
				if _, _, _, err := k.ReadRunEvents(runID, 0, 50); err != nil {
					t.Errorf("iter %d ReadRunEvents err=%v", i, err)
					return
				}
			}
		}()
		wg.Wait()
		if err := <-watchErr; err != nil {
			t.Fatalf("iter %d WatchRun err=%v", i, err)
		}
		cancel()
		if !watchDone || len(watchSeq) != int(total) {
			t.Fatalf("iter %d watchDone=%t len(watchSeq)=%d want %d", i, watchDone, len(watchSeq), total)
		}
		for idx, got := range watchSeq {
			if got != uint64(idx+1) {
				t.Fatalf("iter %d watchSeq[%d]=%d want %d", i, idx, got, idx+1)
			}
		}
		snap, err := k.GetRun(runID)
		if err != nil || snap.State != succeeded || !snap.CompletionReady || len(snap.Pending) != 0 {
			t.Fatalf("iter %d final snapshot = %+v err=%v", i, snap, err)
		}
	}
}

func TestMachineOnline(t *testing.T) {
	now := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
	cases := []struct {
		name       string
		lastSeen   time.Time
		staleAfter time.Duration
		want       bool
	}{
		{name: "zero last seen", staleAfter: 10 * time.Second, want: false},
		{name: "zero stale after", lastSeen: now, staleAfter: 0, want: false},
		{name: "negative stale after", lastSeen: now, staleAfter: -time.Second, want: false},
		{name: "exact boundary", lastSeen: now.Add(-10 * time.Second), staleAfter: 10 * time.Second, want: true},
		{name: "within boundary", lastSeen: now.Add(-9 * time.Second), staleAfter: 10 * time.Second, want: true},
		{name: "stale beyond boundary", lastSeen: now.Add(-10*time.Second - time.Millisecond), staleAfter: 10 * time.Second, want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := Machine{LastSeen: tc.lastSeen}
			if got := m.Online(now, tc.staleAfter); got != tc.want {
				t.Fatalf("Online() = %t, want %t", got, tc.want)
			}
		})
	}
}

func TestMachinesSortingAndIsolation(t *testing.T) {
	k, client := testKit(t)
	ctx := t.Context()
	for _, id := range []string{"charlie", "alpha", "bravo"} {
		req := &pb.RegisterMachineRequest{Machine: &pb.MachineDescriptor{
			MachineId:         id,
			MaxConcurrentRuns: 1,
			Labels:            map[string]string{"env": "prod"},
			Runtimes:          []*pb.RuntimeDescriptor{{RuntimeId: "fixture", Installed: true, Version: "1.0"}},
		}}
		if _, err := client.RegisterMachine(ctx, request(id, req)); err != nil {
			t.Fatal(err)
		}
	}
	// Inject an entry with a nil Descriptor to verify map-key sorting fallback.
	k.mu.Lock()
	k.machines["aardvark"] = Machine{LastSeen: time.Now()}
	k.mu.Unlock()

	got := k.Machines()
	wantKeys := []string{"", "alpha", "bravo", "charlie"}
	if len(got) != len(wantKeys) {
		t.Fatalf("len(Machines()) = %d, want %d", len(got), len(wantKeys))
	}
	for i, wantID := range wantKeys {
		if got[i].Descriptor.GetMachineId() != wantID {
			t.Fatalf("Machines()[%d].MachineId = %q, want %q", i, got[i].Descriptor.GetMachineId(), wantID)
		}
	}
	if got[0].Descriptor != nil {
		t.Fatalf("expected nil descriptor for map-key fallback entry, got %+v", got[0].Descriptor)
	}

	// Mutating returned descriptor must not affect internal Kit state.
	got[1].Descriptor.Labels["env"] = "mutated"
	got[1].Descriptor.Runtimes[0].Version = "mutated"
	got[1].Descriptor.MachineId = "tampered"

	again, ok := k.Machine("alpha")
	if !ok {
		t.Fatal("alpha missing")
	}
	if again.Descriptor.GetMachineId() != "alpha" || again.Descriptor.GetLabels()["env"] != "prod" || again.Descriptor.GetRuntimes()[0].GetVersion() != "1.0" {
		t.Fatalf("internal machine descriptor was mutated: %+v", again.Descriptor)
	}
}

func TestListRunsOrderAndIsolation(t *testing.T) {
	k, client := testKit(t)
	ctx := t.Context()
	register(t, ctx, client, "worker")

	if got := k.ListRuns(); len(got) != 0 {
		t.Fatalf("expected empty ListRuns, got %+v", got)
	}

	ids := []string{"run-z", "run-a", "run-m"}
	for _, id := range ids {
		if _, err := k.StartRun(&pb.RunSpec{RunId: id, RuntimeId: "fixture", Model: "m-" + id}, "worker"); err != nil {
			t.Fatal(err)
		}
	}
	cl := claim(t, ctx, client, "worker").GetRuns()
	if len(cl) != 1 || cl[0].GetSpec().GetRunId() != "run-z" {
		t.Fatalf("expected run-z claimed, got %+v", cl)
	}
	epoch := cl[0].GetLease().GetLeaseEpoch()
	reqRec := record(1, requested, "req-1")
	reqRec.RunId, reqRec.StreamId = "run-z", "wal"
	if _, err := client.PushEvents(ctx, request("worker", &pb.PushEventsRequest{
		MachineId: "worker", RunId: "run-z", StreamId: "wal", LeaseEpoch: epoch,
		Records: []*pb.RecordEnvelope{reqRec},
	})); err != nil {
		t.Fatal(err)
	}

	runs := k.ListRuns()
	if len(runs) != len(ids) {
		t.Fatalf("len(ListRuns()) = %d, want %d", len(runs), len(ids))
	}
	for i, wantID := range ids {
		if runs[i].ID != wantID {
			t.Fatalf("ListRuns()[%d].ID = %q, want %q", i, runs[i].ID, wantID)
		}
	}
	if len(runs[0].Pending) != 1 || runs[0].Pending[0].GetRequestId() != "req-1" {
		t.Fatalf("expected pending interaction on run-z, got %+v", runs[0].Pending)
	}

	// Mutating snapshot must not affect internal Kit state.
	runs[0].Pending[0].RequestId = "mutated"
	runs[0].Pending[0] = nil

	// Complete run-z and verify Completion snapshot isolation as well.
	if _, err := client.CompleteRun(ctx, request("worker", &pb.CompleteRunRequest{
		MachineId: "worker", RunId: "run-z", LeaseEpoch: epoch,
		TerminalState: succeeded, CompletedAt: timestamppb.Now(),
	})); err != nil {
		t.Fatal(err)
	}
	snap, err := k.GetRun("run-z")
	if err != nil {
		t.Fatal(err)
	}
	if snap.State != succeeded {
		t.Fatalf("expected succeeded state, got %s", snap.State)
	}

	// Re-check pending isolation before completion via a second run.
	cl2 := claim(t, ctx, client, "worker").GetRuns()
	if len(cl2) != 1 || cl2[0].GetSpec().GetRunId() != "run-a" {
		t.Fatalf("expected run-a claimed, got %+v", cl2)
	}
	epoch2 := cl2[0].GetLease().GetLeaseEpoch()
	reqRec2 := record(1, requested, "req-2")
	reqRec2.RunId, reqRec2.StreamId = "run-a", "wal-2"
	if _, err := client.PushEvents(ctx, request("worker", &pb.PushEventsRequest{
		MachineId: "worker", RunId: "run-a", StreamId: "wal-2", LeaseEpoch: epoch2,
		Records: []*pb.RecordEnvelope{reqRec2},
	})); err != nil {
		t.Fatal(err)
	}
	list1 := k.ListRuns()
	list1[0].Completion.RunId = "tampered-completion"
	list1[1].Pending[0].RequestId = "tampered-req"
	list2 := k.ListRuns()
	if list2[0].Completion.GetRunId() != "run-z" {
		t.Fatalf("Completion snapshot leaked mutation: %+v", list2[0].Completion)
	}
	if len(list2[1].Pending) != 1 || list2[1].Pending[0].GetRequestId() != "req-2" {
		t.Fatalf("Pending snapshot leaked mutation: %+v", list2[1].Pending)
	}

	// Concurrent ListRuns and StartRun/Machines safety under -race.
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for range 20 {
			_ = k.ListRuns()
			_ = k.Machines()
		}
	}()
	go func() {
		defer wg.Done()
		for range 20 {
			_, _ = k.StartRun(&pb.RunSpec{RuntimeId: "fixture"}, "worker")
		}
	}()
	wg.Wait()
}

func TestBundleGetterAndIsolation(t *testing.T) {
	k, _ := testKit(t)

	if got := k.Bundle(""); got != nil {
		t.Fatalf("expected nil default bundle when unset, got %+v", got)
	}
	if got := k.Bundle("machine-1"); got != nil {
		t.Fatalf("expected nil machine bundle when unset, got %+v", got)
	}

	defaultBundle := &pb.CapabilityBundle{
		BundleVersion: "default-v1",
		Skills:        []*pb.SkillSpec{{Name: "review", Description: "Code review", Content: "check tests"}},
		InstructionLayers: []*pb.InstructionLayer{
			{Id: "base", Scope: "org", Priority: 10, Content: "be concise"},
		},
		McpServers: []*pb.McpServerSpec{{Name: "docs", Transport: "stdio"}},
	}
	if err := k.SetBundle("", defaultBundle); err != nil {
		t.Fatal(err)
	}

	gotDefault := k.Bundle("any-machine")
	if gotDefault == nil || gotDefault.GetBundleVersion() != "default-v1" ||
		len(gotDefault.GetSkills()) != 1 || gotDefault.GetSkills()[0].GetName() != "review" ||
		len(gotDefault.GetInstructionLayers()) != 1 || gotDefault.GetInstructionLayers()[0].GetContent() != "be concise" {
		t.Fatalf("unexpected default bundle for arbitrary machine: %+v", gotDefault)
	}

	// Mutating the returned bundle must not mutate Kit's internal state.
	gotDefault.BundleVersion = "mutated"
	gotDefault.Skills[0].Content = "corrupted"
	gotDefault.InstructionLayers[0].Content = "corrupted"
	gotDefault.McpServers[0].Name = "corrupted"

	againDefault := k.Bundle("other-machine")
	if againDefault.GetBundleVersion() != "default-v1" ||
		againDefault.GetSkills()[0].GetContent() != "check tests" ||
		againDefault.GetInstructionLayers()[0].GetContent() != "be concise" ||
		againDefault.GetMcpServers()[0].GetName() != "docs" {
		t.Fatalf("default bundle internal state was mutated: %+v", againDefault)
	}

	// Machine-specific bundle overrides default without affecting other machines.
	override := &pb.CapabilityBundle{
		BundleVersion: "machine-1-v2",
		McpServers:    []*pb.McpServerSpec{{Name: "special", Locked: true}},
	}
	if err := k.SetBundle("machine-1", override); err != nil {
		t.Fatal(err)
	}
	gotOverride := k.Bundle("machine-1")
	if gotOverride == nil || gotOverride.GetBundleVersion() != "machine-1-v2" ||
		len(gotOverride.GetMcpServers()) != 1 || !gotOverride.GetMcpServers()[0].GetLocked() {
		t.Fatalf("unexpected machine override bundle: %+v", gotOverride)
	}
	if other := k.Bundle("machine-2"); other.GetBundleVersion() != "default-v1" {
		t.Fatalf("override leaked to other machine: %+v", other)
	}

	// Mutating override snapshot must not affect Kit's internal state.
	gotOverride.BundleVersion = "tampered"
	gotOverride.McpServers[0].Name = "tampered"
	if check := k.Bundle("machine-1"); check.GetBundleVersion() != "machine-1-v2" || check.GetMcpServers()[0].GetName() != "special" {
		t.Fatalf("machine override internal state was mutated: %+v", check)
	}

	// Removing override falls back to default bundle.
	if err := k.SetBundle("machine-1", nil); err != nil {
		t.Fatal(err)
	}
	if fallback := k.Bundle("machine-1"); fallback.GetBundleVersion() != "default-v1" {
		t.Fatalf("expected fallback to default bundle after clearing override, got %+v", fallback)
	}
}
