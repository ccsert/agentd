package transport

import (
	"context"
	"encoding/base64"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/events"
	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/store/sqlite"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"
)

const (
	fullSync     = pb.LocalSyncMode_LOCAL_SYNC_MODE_FULL_REDACTED
	metadataSync = pb.LocalSyncMode_LOCAL_SYNC_MODE_METADATA_USAGE
	sharedMode   = pb.CollaborationMode_COLLABORATION_MODE_SHARED
)

func hybridFixture(t *testing.T) (*sqlite.Store, *core.Kernel, *events.Bus) {
	t.Helper()
	store, err := sqlite.Open(t.Context(), filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	bus := events.NewBus()
	kernel := core.NewKernel(spi.NewRuntimeRegistry(), nil, store, bus)
	kernel.SetHybridPolicy(core.HybridPolicy{Profile: "hybrid", LocalSyncMode: fullSync})
	return store, kernel, bus
}

func seedHybridRun(t *testing.T, store *sqlite.Store, id string, mode pb.LocalSyncMode) spi.RunRecord {
	t.Helper()
	ctx := t.Context()
	run := spi.RunRecord{RunID: id, SessionID: id + "-session", StreamID: id + "-stream",
		RuntimeID: "fixture", State: pb.RunState_RUN_STATE_RUNNING}
	if err := store.UpsertRun(ctx, run); err != nil {
		t.Fatal(err)
	}
	if err := store.CreateEventStream(ctx, run.StreamID, "", id, run.SessionID); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertRunHybridMeta(ctx, spi.RunHybridMeta{
		RunID: id, Origin: pb.RunOrigin_RUN_ORIGIN_LOCAL, LocalSyncMode: mode,
		CollaborationMode: pb.CollaborationMode_COLLABORATION_MODE_LOCAL_ONLY,
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.AppendRecord(ctx, &pb.RecordEnvelope{
		RunId: id, SessionId: run.SessionID, StreamId: run.StreamID, Seq: 1,
		Payload: &pb.RecordEnvelope_SemanticEvent{SemanticEvent: &pb.SemanticEvent{
			Kind: pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA, Text: "assistant",
		}},
	}); err != nil {
		t.Fatal(err)
	}
	return run
}

func waitHybrid(t *testing.T, label string, check func() bool) {
	t.Helper()
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for !check() {
		select {
		case <-timer.C:
			t.Fatalf("timed out waiting for %s", label)
		case <-ticker.C:
		}
	}
}

func TestDaemonHybridRPCsAndWatcherCleanup(t *testing.T) {
	store, kernel, bus := hybridFixture(t)
	cfg := config.Config{ControlPlaneEndpoint: "http://configured"}
	daemon := NewDaemonServer(cfg, "machine", kernel).WithEventBus(bus).WithEventBus(bus)
	server := httptest.NewServer(daemon.Handler())
	defer server.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	client := agentdv1connect.NewDaemonServiceClient(server.Client(), server.URL)
	status := func(want bool) {
		t.Helper()
		resp, err := client.GetStatus(ctx, connect.NewRequest(&pb.GetStatusRequest{}))
		if err != nil || resp.Msg.GetConnectedToControlPlane() != want {
			t.Fatalf("status: %v, %v", resp, err)
		}
	}
	status(false)
	withoutBus, err := NewDaemonServer(cfg, "machine", kernel).GetStatus(ctx, nil)
	if err != nil || !withoutBus.Msg.GetConnectedToControlPlane() {
		t.Fatalf("legacy GetStatus fallback: %v, %v", withoutBus, err)
	}

	watchCtx, stopWatch := context.WithCancel(ctx)
	defer stopWatch()
	stream, err := client.WatchDaemonEvents(watchCtx, connect.NewRequest(&pb.WatchDaemonEventsRequest{}))
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	watchers := func(want int) bool {
		daemon.events.mu.Lock()
		defer daemon.events.mu.Unlock()
		return daemon.events.watchers == want
	}
	waitHybrid(t, "one event subscriber", func() bool { return watchers(1) })
	next := func(kind pb.DaemonEventKind) *pb.DaemonEvent {
		t.Helper()
		if !stream.Receive() {
			t.Fatalf("watch failed: %v", stream.Err())
		}
		event := stream.Msg().GetEvent()
		if event.GetKind() != kind || !event.GetOccurredAt().IsValid() {
			t.Fatalf("unexpected event: %v", event)
		}
		return event
	}
	bus.Publish(ctx, spi.Event{Kind: spi.EventControlPlaneStateChanged, ConnectedToControlPlane: true})
	if !next(pb.DaemonEventKind_DAEMON_EVENT_KIND_CONTROL_PLANE_STATE_CHANGED).GetConnectedToControlPlane() {
		t.Fatal("missing connected state on event")
	}
	status(true)
	run := seedHybridRun(t, store, "local", fullSync)
	seedHybridRun(t, store, "other", metadataSync)
	bus.Publish(ctx, spi.Event{Kind: spi.EventRunStarted, RunID: run.RunID})
	if event := next(pb.DaemonEventKind_DAEMON_EVENT_KIND_RUN_STARTED); event.GetRun().GetRunId() != run.RunID {
		t.Fatalf("missing started run: %v", event)
	}
	list, err := client.ListRuns(ctx, connect.NewRequest(&pb.ListRunsRequest{Limit: 1}))
	if err != nil || len(list.Msg.GetRuns()) != 1 || list.Msg.GetNextCursor() == "" {
		t.Fatalf("first run page: %v, %v", list, err)
	}
	page, err := client.ListRuns(ctx, connect.NewRequest(&pb.ListRunsRequest{Limit: 1, Cursor: list.Msg.GetNextCursor()}))
	if err != nil || len(page.Msg.GetRuns()) != 1 || page.Msg.GetRuns()[0].GetRunId() == list.Msg.GetRuns()[0].GetRunId() {
		t.Fatalf("second run page: %v, %v", page, err)
	}
	for _, cursor := range []string{"?", base64.RawURLEncoding.EncodeToString([]byte("bad time|id"))} {
		if _, err := client.ListRuns(ctx, connect.NewRequest(&pb.ListRunsRequest{Cursor: cursor})); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Fatalf("invalid cursor error: %v", err)
		}
	}
	set := func(id string, mode pb.CollaborationMode) (*connect.Response[pb.SetRunCollaborationResponse], error) {
		return client.SetRunCollaboration(ctx, connect.NewRequest(&pb.SetRunCollaborationRequest{RunId: id, CollaborationMode: mode}))
	}
	if _, err := set("missing", sharedMode); connect.CodeOf(err) != connect.CodeNotFound {
		t.Fatalf("missing run error: %v", err)
	}
	if _, err := set(run.RunID, 0); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("invalid collaboration policy error: %v", err)
	}
	if result, err := set(run.RunID, sharedMode); err != nil || result.Msg.GetRun().GetCollaborationMode() != sharedMode {
		t.Fatalf("share run: %v, %v", result, err)
	}
	if got := next(pb.DaemonEventKind_DAEMON_EVENT_KIND_COLLABORATION_UPDATED).GetRun(); got.GetCollaborationMode() != sharedMode {
		t.Fatalf("collaboration event: %v", got)
	}
	if err := kernel.ApplyCapabilityBundle(ctx, &pb.CapabilityBundle{BundleVersion: "v2",
		Policy:     &pb.PolicyGuardrails{DeniedRuntimes: []string{"denied"}},
		McpServers: []*pb.McpServerSpec{{Name: "locked", BearerToken: "fixture-token"}},
	}); err != nil {
		t.Fatal(err)
	}
	if got := next(pb.DaemonEventKind_DAEMON_EVENT_KIND_CAPABILITY_BUNDLE_UPDATED).GetCapabilityBundleVersion(); got != "v2" {
		t.Fatalf("capability version: %q", got)
	}
	cap, err := client.GetEffectiveCapabilities(ctx, connect.NewRequest(&pb.GetEffectiveCapabilitiesRequest{}))
	if err != nil || cap.Msg.GetActiveBundle().GetBundleVersion() != "v2" ||
		cap.Msg.GetActiveBundle().GetMcpServers()[0].GetBearerToken() != "" {
		t.Fatalf("capabilities: %v, %v", cap, err)
	}
	_, err = client.StartRun(ctx, connect.NewRequest(&pb.StartRunRequest{Spec: &pb.RunSpec{RuntimeId: "denied"}}))
	if connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("start policy error: %v", err)
	}
	run.State = pb.RunState_RUN_STATE_SUCCEEDED
	if err := store.UpsertRun(ctx, run); err != nil {
		t.Fatal(err)
	}
	bus.Publish(ctx, spi.Event{Kind: spi.EventRunCompleted, RunID: run.RunID})
	if got := next(pb.DaemonEventKind_DAEMON_EVENT_KIND_RUN_COMPLETED).GetRun(); got.GetState() != run.State {
		t.Fatalf("completed event: %v", got)
	}
	bus.Publish(ctx, spi.Event{Kind: spi.EventControlPlaneStateChanged})
	if next(pb.DaemonEventKind_DAEMON_EVENT_KIND_CONTROL_PLANE_STATE_CHANGED).GetConnectedToControlPlane() {
		t.Fatal("disconnect event reported connected")
	}
	status(false)
	stopWatch()
	waitHybrid(t, "event subscriber removed", func() bool { return watchers(0) })
}

func TestDaemonCompactRun(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status pb.DeliveryStatus
	}{
		{"compacting", pb.DeliveryStatus_DELIVERY_STATUS_STARTED},
		{"unsupported", pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, kernel, _ := hybridFixture(t)
			t.Cleanup(func() {
				ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				defer cancel()
				if err := kernel.Shutdown(ctx); err != nil {
					t.Error(err)
				}
			})
			base := &compactTestRun{events: make(chan *pb.RecordEnvelope)}
			compacting := &compactingTestRun{compactTestRun: base, instructions: make(chan string, 2)}
			var session spi.RuntimeSession = base
			if tc.name == "compacting" {
				session = compacting
			}
			kernel.Runtimes().MustRegister(compactTestDriver{session: session})
			daemon := NewDaemonServer(config.Config{}, "machine", kernel)
			server := httptest.NewServer(daemon.Handler())
			defer server.Close()
			client := agentdv1connect.NewDaemonServiceClient(server.Client(), server.URL)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			run, err := client.StartRun(ctx, connect.NewRequest(&pb.StartRunRequest{Spec: &pb.RunSpec{RuntimeId: "compact-test"}}))
			if err != nil {
				t.Fatal(err)
			}
			runID := run.Msg.GetRunId()
			compact := func(runID, commandID, instructions string) (*pb.CommandResult, error) {
				reply, err := client.CompactRun(ctx, connect.NewRequest(&pb.CompactRunRequest{
					RunId: runID, CommandId: commandID, Instructions: instructions,
				}))
				if err != nil {
					return nil, err
				}
				return reply.Msg.GetResult(), nil
			}
			for _, invalidID := range []string{"", " \t ", "unknown"} {
				if _, err := compact(invalidID, "compact-id", ""); connect.CodeOf(err) != connect.CodeInvalidArgument {
					t.Fatalf("invalid ID %q: %v", invalidID, err)
				}
			}
			result, err := compact(runID, "compact-id", "keep decisions")
			if err != nil || result.GetRunId() != runID || result.GetCommandId() != "compact-id" ||
				result.GetDeliveryStatus() != tc.status || result.GetAccepted() != (tc.name == "compacting") {
				t.Fatalf("compact: %v, %v", result, err)
			}
			replayed, err := compact(runID, "compact-id", "changed instructions")
			if err != nil || !proto.Equal(result, replayed) {
				t.Fatalf("receipt changed on retry: %v, %v", replayed, err)
			}
			if tc.name == "unsupported" {
				if result.GetFailure().GetCode() != pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION {
					t.Fatalf("unsupported receipt: %v", result)
				}
				return
			}
			if len(compacting.instructions) != 1 || <-compacting.instructions != "keep decisions" {
				t.Fatal("compaction did not dispatch exactly once with the original instructions")
			}
			if _, err := compact(runID, "compact-fail", ""); connect.CodeOf(err) != connect.CodeInternal {
				t.Fatalf("runtime error: %v", err)
			}
		})
	}
}

type compactTestDriver struct {
	session spi.RuntimeSession
}

func (compactTestDriver) ID() string     { return "compact-test" }
func (compactTestDriver) Source() string { return "test" }
func (compactTestDriver) Family() pb.ProtocolFamily {
	return pb.ProtocolFamily_PROTOCOL_FAMILY_PLUGIN
}
func (d compactTestDriver) Probe(context.Context, pb.ProbeLevel) (*pb.RuntimeDescriptor, error) {
	return &pb.RuntimeDescriptor{RuntimeId: d.ID(), Installed: true}, nil
}
func (d compactTestDriver) OpenSession(context.Context, spi.OpenRequest) (spi.RuntimeSession, error) {
	return d.session, nil
}

func TestDaemonSessionRPCs(t *testing.T) {
	_, kernel, _ := hybridFixture(t)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := kernel.Shutdown(ctx); err != nil {
			t.Error(err)
		}
	})
	driver := sessionRPCTestDriver{opened: make(chan *pb.RunSpec, 2)}
	kernel.Runtimes().MustRegister(driver)
	kernel.Runtimes().MustRegister(compactTestDriver{})
	server := httptest.NewServer(NewDaemonServer(config.Config{}, "machine", kernel).Handler())
	defer server.Close()
	client := agentdv1connect.NewDaemonServiceClient(server.Client(), server.URL)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	for _, tc := range []struct {
		runtime string
		code    connect.Code
	}{
		{"", connect.CodeInvalidArgument},
		{"missing", connect.CodeFailedPrecondition},
		{"compact-test", connect.CodeUnimplemented},
	} {
		_, err := client.ListRuntimeSessions(ctx, connect.NewRequest(&pb.ListRuntimeSessionsRequest{RuntimeId: tc.runtime}))
		if connect.CodeOf(err) != tc.code {
			t.Fatalf("list runtime %q: got %v, want %v", tc.runtime, err, tc.code)
		}
	}
	list := func(cursor string) *pb.ListRuntimeSessionsResponse {
		t.Helper()
		result, err := client.ListRuntimeSessions(ctx, connect.NewRequest(&pb.ListRuntimeSessionsRequest{
			RuntimeId: driver.ID(), Workdir: "project", Limit: 1, Cursor: cursor,
		}))
		if err != nil || len(result.Msg.GetSessions()) != 1 {
			t.Fatalf("list page %q: %v, %v", cursor, result, err)
		}
		return result.Msg
	}
	first := list("")
	if session := first.GetSessions()[0]; session.GetRuntimeId() != driver.ID() ||
		session.GetNativeSessionHandle() != "native-first" || session.GetWorkdir() != "project" || first.GetNextCursor() != "middle" {
		t.Fatalf("unexpected first page: %v", first)
	}
	next := list(first.GetNextCursor())
	if next.GetSessions()[0].GetNativeSessionHandle() != "native-second" || next.GetNextCursor() != "" {
		t.Fatalf("unexpected next page: %v", next)
	}

	source, err := client.StartRun(ctx, connect.NewRequest(&pb.StartRunRequest{Spec: &pb.RunSpec{
		RuntimeId: driver.ID(), RunId: "source", Model: "source-model",
	}}))
	if err != nil {
		t.Fatal(err)
	}
	<-driver.opened
	fork := func(id string, spec *pb.RunSpec) (*connect.Response[pb.ForkRunResponse], error) {
		return client.ForkRun(ctx, connect.NewRequest(&pb.ForkRunRequest{SourceRunId: id, OverrideSpec: spec}))
	}
	for _, tc := range []struct {
		id   string
		spec *pb.RunSpec
		code connect.Code
	}{
		{"", nil, connect.CodeInvalidArgument},
		{"missing", nil, connect.CodeNotFound},
		{"source", &pb.RunSpec{RunId: "source"}, connect.CodeInvalidArgument},
		{"source", &pb.RunSpec{RuntimeId: "compact-test"}, connect.CodeFailedPrecondition},
	} {
		if _, err := fork(tc.id, tc.spec); connect.CodeOf(err) != tc.code {
			t.Fatalf("fork %q (%v): got %v, want %v", tc.id, tc.spec, err, tc.code)
		}
	}
	override := &pb.RunSpec{RunId: "new-run", Prompt: "fork input"}
	forked, err := fork("source", override)
	if err != nil {
		t.Fatal(err)
	}
	if msg := forked.Msg; msg.GetRunId() != "new-run" || msg.GetSessionId() == "" ||
		msg.GetSessionId() == source.Msg.GetSessionId() || msg.GetStreamId() != "new-run-stream" ||
		msg.GetState() != pb.RunState_RUN_STATE_RUNNING || msg.GetSourceNativeSessionHandle() != "source-native" {
		t.Fatalf("unexpected fork receipt: %v", msg)
	}
	select {
	case spec := <-driver.opened:
		if !spec.GetForkSession() || spec.GetNativeSessionHandle() != "source-native" ||
			spec.GetPrompt() != override.GetPrompt() || spec.GetModel() != "source-model" || spec.GetWorkspace() != nil {
			t.Fatalf("unexpected fork spec: %v", spec)
		}
	default:
		t.Fatal("fork did not open a session")
	}
	if _, err := fork("source", override); connect.CodeOf(err) != connect.CodeAlreadyExists {
		t.Fatalf("duplicate fork ID: %v", err)
	}
	if err := kernel.ApplyCapabilityBundle(ctx, &pb.CapabilityBundle{
		Policy: &pb.PolicyGuardrails{DeniedRuntimes: []string{driver.ID()}},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := fork("source", nil); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("fork denied by policy: %v", err)
	}
}

type sessionRPCTestDriver struct {
	compactTestDriver
	opened chan *pb.RunSpec
}

func (sessionRPCTestDriver) ID() string { return "session-test" }

func (d sessionRPCTestDriver) Probe(context.Context, pb.ProbeLevel) (*pb.RuntimeDescriptor, error) {
	return &pb.RuntimeDescriptor{RuntimeId: d.ID(), Installed: true,
		Capabilities: &pb.RuntimeCapabilities{SupportsFork: true, SupportsSessionList: true}}, nil
}

func (d sessionRPCTestDriver) OpenSession(_ context.Context, req spi.OpenRequest) (spi.RuntimeSession, error) {
	d.opened <- req.Spec
	return &sessionRPCTestRun{
		compactTestRun: compactTestRun{events: make(chan *pb.RecordEnvelope)},
		runID:          req.Spec.GetRunId(),
	}, nil
}

func (sessionRPCTestDriver) ListSessions(_ context.Context, workdir string, limit int, cursor string) ([]*pb.RuntimeSessionInfo, string, error) {
	if workdir != "project" || limit != 1 {
		return nil, "", errors.New("unexpected list arguments")
	}
	if cursor == "" {
		return []*pb.RuntimeSessionInfo{{NativeSessionHandle: "native-first", Workdir: workdir}}, "middle", nil
	}
	if cursor == "middle" {
		return []*pb.RuntimeSessionInfo{{NativeSessionHandle: "native-second", Workdir: workdir}}, "", nil
	}
	return nil, "", errors.New("unexpected cursor")
}

type sessionRPCTestRun struct {
	compactTestRun
	runID string
}

func (s *sessionRPCTestRun) StreamID() string            { return s.runID + "-stream" }
func (s *sessionRPCTestRun) NativeSessionHandle() string { return s.runID + "-native" }

type compactTestRun struct {
	events chan *pb.RecordEnvelope
}

func (*compactTestRun) StreamID() string                               { return "compact-stream" }
func (*compactTestRun) NativeSessionHandle() string                    { return "compact-native" }
func (*compactTestRun) EffectiveCapabilities() *pb.RuntimeCapabilities { return nil }
func (s *compactTestRun) Events() <-chan *pb.RecordEnvelope            { return s.events }
func (*compactTestRun) Abort(context.Context, string) error            { return nil }
func (*compactTestRun) Withdraw(context.Context, string) error         { return nil }
func (*compactTestRun) AnswerInteraction(context.Context, *pb.AnswerInteractionCommand) error {
	return nil
}
func (*compactTestRun) Deliver(context.Context, string, *pb.ActorRef, *pb.DeliverInputCommand) (*pb.CommandResult, error) {
	return nil, errors.New("unexpected delivery")
}
func (s *compactTestRun) Close(context.Context, bool) pb.CleanupState {
	close(s.events)
	return pb.CleanupState_CLEANUP_STATE_CONFIRMED
}

type compactingTestRun struct {
	*compactTestRun
	instructions chan string
}

func (s *compactingTestRun) Compact(_ context.Context, commandID, instructions string) (*pb.CommandResult, error) {
	if commandID == "compact-fail" {
		return nil, errors.New("compaction failed")
	}
	s.instructions <- instructions
	return &pb.CommandResult{Accepted: true, DeliveryStatus: pb.DeliveryStatus_DELIVERY_STATUS_STARTED}, nil
}

type hybridTestPlane struct {
	agentdv1connect.UnimplementedControlPlaneServiceHandler
	lastClaim atomic.Int32
	claimed   *pb.ClaimedRun
	snapshots []*pb.SyncLocalRunRequest
	pushes    []*pb.PushLocalEventsRequest
	ackedSeq  uint64
	pushCodes map[string]connect.Code
}

func (p *hybridTestPlane) RegisterMachine(context.Context, *connect.Request[pb.RegisterMachineRequest]) (*connect.Response[pb.RegisterMachineResponse], error) {
	return connect.NewResponse(&pb.RegisterMachineResponse{ServerCapabilities: []string{"poll_only"}, HeartbeatIntervalSeconds: 1}), nil
}

func (p *hybridTestPlane) Heartbeat(context.Context, *connect.Request[pb.HeartbeatRequest]) (*connect.Response[pb.HeartbeatResponse], error) {
	return connect.NewResponse(&pb.HeartbeatResponse{CapabilityBundleVersion: "advertised"}), nil
}

func (p *hybridTestPlane) ClaimRuns(_ context.Context, req *connect.Request[pb.ClaimRunsRequest]) (*connect.Response[pb.ClaimRunsResponse], error) {
	p.lastClaim.Store(req.Msg.GetMaxClaims())
	return connect.NewResponse(&pb.ClaimRunsResponse{Runs: []*pb.ClaimedRun{p.claimed}}), nil
}

func (p *hybridTestPlane) SyncLocalRun(_ context.Context, req *connect.Request[pb.SyncLocalRunRequest]) (*connect.Response[pb.SyncLocalRunResponse], error) {
	p.snapshots = append(p.snapshots, req.Msg)
	return connect.NewResponse(&pb.SyncLocalRunResponse{Accepted: true}), nil
}

func (p *hybridTestPlane) PushLocalEvents(_ context.Context, req *connect.Request[pb.PushLocalEventsRequest]) (*connect.Response[pb.PushLocalEventsResponse], error) {
	p.pushes = append(p.pushes, req.Msg)
	if code, ok := p.pushCodes[req.Msg.GetRunId()]; ok {
		return nil, connect.NewError(code, errors.New("refused"))
	}
	return connect.NewResponse(&pb.PushLocalEventsResponse{AckedSeq: p.ackedSeq}), nil
}

func (p *hybridTestPlane) SyncCapabilityBundle(_ context.Context, req *connect.Request[pb.SyncCapabilityBundleRequest]) (*connect.Response[pb.SyncCapabilityBundleResponse], error) {
	if req.Msg.GetCurrentVersion() == "advertised" {
		return connect.NewResponse(&pb.SyncCapabilityBundleResponse{}), nil
	}
	return connect.NewResponse(&pb.SyncCapabilityBundleResponse{Changed: true, Bundle: &pb.CapabilityBundle{BundleVersion: "advertised"}}), nil
}

func hybridHTTPServer(t *testing.T, plane agentdv1connect.ControlPlaneServiceHandler) *httptest.Server {
	t.Helper()
	_, handler := agentdv1connect.NewControlPlaneServiceHandler(plane)
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	return server
}

func syncLocalSnapshotsOnce(ctx context.Context, tunnel *TunnelClient, reg *registration) error {
	jobs, err := tunnel.localSnapshotJobs(ctx, reg, walScanLimit)
	if err != nil {
		return err
	}
	for _, job := range jobs {
		if _, err := job.upload(ctx); err != nil {
			return err
		}
	}
	return nil
}

// The protocol outcome tests exercise exactly one RPC per pending stream.
func uploadLocalWALOnce(ctx context.Context, tunnel *TunnelClient, reg *registration) error {
	jobs, err := tunnel.localWALJobs(ctx, reg, walScanLimit)
	if err != nil {
		return err
	}
	var batchErr error
	for _, job := range jobs {
		_, err := job.upload(ctx)
		batchErr = errors.Join(batchErr, err)
	}
	return batchErr
}

func TestTunnelHybridSyncWorkers(t *testing.T) {
	store, kernel, _ := hybridFixture(t)
	full := seedHybridRun(t, store, "full", fullSync)
	seedHybridRun(t, store, "metadata", metadataSync)
	seedHybridRun(t, store, "off", pb.LocalSyncMode_LOCAL_SYNC_MODE_OFF)
	plane := &hybridTestPlane{ackedSeq: 2}
	server := hybridHTTPServer(t, plane)
	tunnel := NewTunnelClient(config.Config{Profile: "hybrid", ControlPlaneEndpoint: server.URL}, "machine", "", kernel, store, nil)
	ctx := t.Context()
	reg, err := tunnel.register(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := tunnel.applyHeartbeat(reg, &pb.HeartbeatResponse{CapabilityBundleVersion: "advertised"}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-reg.capRefresh:
	default:
		t.Fatal("heartbeat did not trigger an immediate capability refresh")
	}
	if err := tunnel.syncCapabilities(ctx, reg); err != nil {
		t.Fatal(err)
	}
	hb, err := tunnel.heartbeat(ctx, reg)
	if err != nil || hb.GetCapabilityBundleVersion() != "advertised" {
		t.Fatalf("cached bundle version missing from heartbeat: %v, %v", hb, err)
	}
	if err := syncLocalSnapshotsOnce(ctx, tunnel, reg); err != nil {
		t.Fatal(err)
	}
	if len(plane.snapshots) != 2 {
		t.Fatalf("unexpected snapshots: %v", plane.snapshots)
	}
	for _, snapshot := range plane.snapshots {
		if snapshot.GetMachineId() != "machine" || snapshot.GetRun().GetLocalSyncMode() == pb.LocalSyncMode_LOCAL_SYNC_MODE_OFF {
			t.Fatalf("invalid snapshot: %v", snapshot)
		}
	}
	if pending, err := store.ListPendingLocalRunSyncs(ctx, 32); err != nil || len(pending) != 0 {
		t.Fatalf("snapshots not acknowledged: %v, %v", pending, err)
	}
	if err := uploadLocalWALOnce(ctx, tunnel, reg); err == nil {
		t.Fatal("out of range WAL acknowledgment was accepted")
	}
	if _, acked, err := store.GetStreamCursor(ctx, full.StreamID); err != nil || acked != 0 {
		t.Fatalf("invalid acknowledgment moved the cursor to %d: %v", acked, err)
	}
	plane.ackedSeq = 1
	if err := uploadLocalWALOnce(ctx, tunnel, reg); err != nil {
		t.Fatal(err)
	}
	if _, acked, err := store.GetStreamCursor(ctx, full.StreamID); err != nil || acked != 1 {
		t.Fatalf("valid acknowledgment did not move the cursor: %d, %v", acked, err)
	}
	if len(plane.pushes) != 2 {
		t.Fatalf("unexpected local WAL pushes: %v", plane.pushes)
	}
	for _, push := range plane.pushes {
		if push.GetMachineId() != "machine" || push.GetRunId() != full.RunID || push.GetStreamId() != full.StreamID || len(push.GetRecords()) != 1 {
			t.Fatalf("non-full stream or wrong payload: %v", push)
		}
	}
}

type legacyHybridPlane struct {
	hybridTestPlane
}

func (*legacyHybridPlane) SyncLocalRun(context.Context, *connect.Request[pb.SyncLocalRunRequest]) (*connect.Response[pb.SyncLocalRunResponse], error) {
	return nil, connect.NewError(connect.CodeUnimplemented, errors.New("legacy RPC"))
}
func (*legacyHybridPlane) PushLocalEvents(context.Context, *connect.Request[pb.PushLocalEventsRequest]) (*connect.Response[pb.PushLocalEventsResponse], error) {
	return nil, connect.NewError(connect.CodeUnimplemented, errors.New("legacy RPC"))
}
func (*legacyHybridPlane) SyncCapabilityBundle(context.Context, *connect.Request[pb.SyncCapabilityBundleRequest]) (*connect.Response[pb.SyncCapabilityBundleResponse], error) {
	return nil, connect.NewError(connect.CodeUnimplemented, errors.New("legacy RPC"))
}

func TestTunnelHybridLegacyAndDisabledDispatch(t *testing.T) {
	store, kernel, bus := hybridFixture(t)
	run := seedHybridRun(t, store, "local", fullSync)
	acked := seedHybridRun(t, store, "local-acked", fullSync)
	if err := store.MarkLocalRunSyncAcked(t.Context(), acked.RunID, 1); err != nil {
		t.Fatal(err)
	}
	plane := &legacyHybridPlane{}
	plane.lastClaim.Store(-1)
	plane.claimed = &pb.ClaimedRun{Spec: &pb.RunSpec{RunId: "unsolicited"}, Lease: &pb.LeaseRef{LeaseEpoch: 1}}
	_, handler := agentdv1connect.NewControlPlaneServiceHandler(plane)
	var capabilities, runs, pushes, claims atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case agentdv1connect.ControlPlaneServiceSyncCapabilityBundleProcedure:
			capabilities.Add(1)
		case agentdv1connect.ControlPlaneServiceSyncLocalRunProcedure:
			runs.Add(1)
		case agentdv1connect.ControlPlaneServicePushLocalEventsProcedure:
			pushes.Add(1)
		case agentdv1connect.ControlPlaneServiceClaimRunsProcedure:
			claims.Add(1)
		}
		handler.ServeHTTP(w, r)
	}))
	defer server.Close()
	cfg := config.Config{ControlPlaneEndpoint: server.URL, Profile: "hybrid",
		MaxConcurrentRuns: 2, RemoteDispatchMode: config.RemoteDispatchModeDisabled}
	daemon := NewDaemonServer(cfg, "machine", kernel).WithEventBus(bus)
	tunnel := NewTunnelClient(cfg, "machine", "", kernel, store, nil).WithEventBus(bus)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); _ = tunnel.RunLoop(ctx) }()
	defer func() { cancel(); <-done }()
	waitHybrid(t, "legacy RPC attempts and continued polling", func() bool {
		return daemon.connectedToControlPlane() && capabilities.Load() > 0 && runs.Load() > 0 &&
			pushes.Load() > 0 && claims.Load() >= 3
	})
	if plane.lastClaim.Load() != 0 || capabilities.Load() != 1 || runs.Load() != 1 || pushes.Load() != 1 {
		t.Fatalf("legacy RPCs or claims retried unexpectedly: %d/%d/%d, MaxClaims=%d",
			capabilities.Load(), runs.Load(), pushes.Load(), plane.lastClaim.Load())
	}
	if _, err := store.GetRun(ctx, "unsolicited"); !errors.Is(err, spi.ErrRunNotFound) {
		t.Fatalf("disabled tunnel acted on a claim: %v", err)
	}
	if saved, err := store.GetRun(ctx, run.RunID); err != nil || saved.State != run.State {
		t.Fatalf("legacy sync altered local run: %v, %v", saved, err)
	}
	cancel()
	<-done
	if daemon.connectedToControlPlane() {
		t.Fatal("tunnel shutdown was not reflected in daemon status")
	}
}

type denyingLifecycleHook struct{ spi.LifecycleHook }

func (denyingLifecycleHook) Name() string           { return "deny" }
func (denyingLifecycleHook) Priority() int          { return 0 }
func (denyingLifecycleHook) Timeout() time.Duration { return time.Second }
func (denyingLifecycleHook) FailurePolicy() pb.HookFailurePolicy {
	return pb.HookFailurePolicy_HOOK_FAILURE_POLICY_UNSPECIFIED
}
func (denyingLifecycleHook) Points() []pb.HookPoint {
	return []pb.HookPoint{pb.HookPoint_HOOK_POINT_BEFORE_START_RUN}
}
func (denyingLifecycleHook) BeforeStartRun(context.Context, *pb.BeforeStartRunRequest) (*pb.BeforeStartRunResponse, error) {
	return &pb.BeforeStartRunResponse{DenyReason: "rejected by hook"}, nil
}

func TestStartRunHookDenialMapsToPermissionDenied(t *testing.T) {
	_, k, _ := hybridFixture(t)
	srv := NewDaemonServer(config.Config{}, "machine", k.WithLifecycleHooks(denyingLifecycleHook{}))
	_, err := srv.StartRun(t.Context(), connect.NewRequest(&pb.StartRunRequest{Spec: &pb.RunSpec{}}))
	if connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("hook denial: %v", err)
	}
}

func TestForkRunHookDenialMapsToPermissionDenied(t *testing.T) {
	_, k, _ := hybridFixture(t)
	driver := sessionRPCTestDriver{opened: make(chan *pb.RunSpec, 1)}
	k.Runtimes().MustRegister(driver)
	srv := NewDaemonServer(config.Config{}, "machine", k)
	source, err := srv.StartRun(t.Context(), connect.NewRequest(&pb.StartRunRequest{Spec: &pb.RunSpec{RuntimeId: driver.ID()}}))
	if err != nil {
		t.Fatal(err)
	}
	k.WithLifecycleHooks(denyingLifecycleHook{})
	_, err = srv.ForkRun(t.Context(), connect.NewRequest(&pb.ForkRunRequest{SourceRunId: source.Msg.GetRunId()}))
	if connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("fork hook denial: %v", err)
	}
}

func TestDaemonWatchReplayAndResync(t *testing.T) {
	_, kernel, bus := hybridFixture(t)
	daemon := NewDaemonServer(config.Config{}, "machine", kernel).WithEventBus(bus)
	server := httptest.NewServer(daemon.Handler())
	defer server.Close()
	client := agentdv1connect.NewDaemonServiceClient(server.Client(), server.URL)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	event := spi.Event{Kind: spi.EventControlPlaneStateChanged}
	for range 3 {
		bus.Publish(ctx, event)
	}
	replay, err := client.WatchDaemonEvents(ctx, connect.NewRequest(&pb.WatchDaemonEventsRequest{AfterSeq: 1}))
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []uint64{2, 3} {
		if !replay.Receive() || replay.Msg().GetEvent().GetSeq() != want || replay.Msg().GetEvent().GetResyncRequired() {
			t.Fatalf("seq %d: %v / %v", want, replay.Msg(), replay.Err())
		}
	}
	replay.Close()
	for range daemonEventHistory {
		bus.Publish(ctx, event)
	}
	stale, err := client.WatchDaemonEvents(ctx, connect.NewRequest(&pb.WatchDaemonEventsRequest{AfterSeq: 1}))
	if err != nil {
		t.Fatal(err)
	}
	defer stale.Close()
	if !stale.Receive() || !stale.Msg().GetEvent().GetResyncRequired() || stale.Msg().GetEvent().GetSeq() != 3+daemonEventHistory {
		t.Fatalf("resync: %v / %v", stale.Msg(), stale.Err())
	}
}

func TestLocalStreamPermanentRejectionsPreserveWAL(t *testing.T) {
	store, kernel, _ := hybridFixture(t)
	denied := seedHybridRun(t, store, "denied", fullSync)
	gone := seedHybridRun(t, store, "gone", fullSync)
	waiting := seedHybridRun(t, store, "waiting", fullSync)
	healthy := seedHybridRun(t, store, "healthy", fullSync)
	gone.State = pb.RunState_RUN_STATE_SUCCEEDED
	if err := store.UpsertRun(t.Context(), gone); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{denied.RunID, gone.RunID, waiting.RunID, healthy.RunID} {
		if err := store.MarkLocalRunSyncAcked(t.Context(), id, 1); err != nil {
			t.Fatal(err)
		}
	}
	plane := &hybridTestPlane{ackedSeq: 1, pushCodes: map[string]connect.Code{
		denied.RunID:  connect.CodePermissionDenied,
		gone.RunID:    connect.CodeNotFound,
		waiting.RunID: connect.CodeNotFound,
	}}
	server := hybridHTTPServer(t, plane)
	cfg := config.Config{Profile: "hybrid", ControlPlaneEndpoint: server.URL}
	for attempt := 0; attempt < 2; attempt++ {
		tunnel := NewTunnelClient(cfg, "machine", "", kernel, store, nil)
		reg, err := tunnel.register(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if err := uploadLocalWALOnce(t.Context(), tunnel, reg); err == nil {
			t.Fatal("active NotFound must remain retryable")
		}
	}
	pushes := make(map[string]int)
	for _, req := range plane.pushes {
		pushes[req.GetRunId()]++
	}
	if pushes[denied.RunID] != 1 || pushes[gone.RunID] != 1 ||
		pushes[healthy.RunID] != 1 || pushes[waiting.RunID] != 2 {
		t.Fatalf("unexpected uploads: %v", pushes)
	}
	for _, run := range []spi.RunRecord{denied, gone} {
		latest, acked, err := store.GetStreamCursor(t.Context(), run.StreamID)
		if err != nil || latest != 1 || acked != 0 {
			t.Fatalf("WAL cursor for %s = %d/%d, %v", run.RunID, acked, latest, err)
		}
	}
}

func TestNewCapabilityBundleResumesActiveLocalUpload(t *testing.T) {
	ctx := t.Context()
	store, kernel, _ := hybridFixture(t)
	active := seedHybridRun(t, store, "active-denied", fullSync)
	terminalRun := seedHybridRun(t, store, "terminal-denied", fullSync)
	metadata := seedHybridRun(t, store, "metadata-denied", metadataSync)
	terminalRun.State = pb.RunState_RUN_STATE_CANCELLED
	if err := store.UpsertRun(ctx, terminalRun); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{active.RunID, terminalRun.RunID, metadata.RunID} {
		if err := store.MarkLocalRunSyncAcked(ctx, id, 1); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.AdvanceAckedSeq(ctx, active.StreamID, 1); err != nil {
		t.Fatal(err)
	}
	if err := store.AppendRecord(ctx, &pb.RecordEnvelope{
		RunId: active.RunID, SessionId: active.SessionID, StreamId: active.StreamID, Seq: 2,
		Payload: &pb.RecordEnvelope_SemanticEvent{SemanticEvent: &pb.SemanticEvent{
			Kind: pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA, Text: "unacked",
		}},
	}); err != nil {
		t.Fatal(err)
	}

	apply := func(version string, allow bool, maxMode pb.LocalSyncMode) {
		t.Helper()
		err := kernel.ApplyCapabilityBundle(ctx, &pb.CapabilityBundle{
			BundleVersion: version,
			Policy:        &pb.PolicyGuardrails{AllowSharedLocalCollaboration: allow, MaxLocalSyncMode: maxMode},
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	apply("v1", false, fullSync)
	plane := &hybridTestPlane{ackedSeq: 2, pushCodes: map[string]connect.Code{
		active.RunID: connect.CodePermissionDenied, terminalRun.RunID: connect.CodeNotFound,
	}}
	server := hybridHTTPServer(t, plane)
	tunnel := NewTunnelClient(config.Config{Profile: "hybrid", ControlPlaneEndpoint: server.URL}, "machine", "", kernel, store, nil)
	reg, err := tunnel.register(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := uploadLocalWALOnce(ctx, tunnel, reg); err != nil || len(plane.pushes) != 2 {
		t.Fatalf("expected active and terminal rejections, pushes=%v err=%v", plane.pushes, err)
	}
	if changed, err := store.RejectLocalEventStream(ctx, metadata.StreamID, spi.LocalUploadRejectPermissionDenied); err != nil || !changed {
		t.Fatalf("seed metadata rejection: changed=%v err=%v", changed, err)
	}

	assertBlocked := func() {
		t.Helper()
		got, err := store.ListUnackedLocalEventStreams(ctx, 10)
		if err != nil || len(got) != 0 {
			t.Fatalf("expected no retryable streams, got=%v err=%v", got, err)
		}
	}
	apply("v1", true, fullSync)
	assertBlocked()
	apply("v2", true, metadataSync)
	assertBlocked()
	apply("v3", true, fullSync)
	if changed, err := kernel.RejectLocalUpload(ctx, active.StreamID, "v2"); err != nil || changed {
		t.Fatalf("late reply reapplied rejection: changed=%v err=%v", changed, err)
	}
	delete(plane.pushCodes, active.RunID)
	if err := uploadLocalWALOnce(ctx, tunnel, reg); err != nil || len(plane.pushes) != 3 {
		t.Fatalf("expected only the active run to resume, pushes=%v err=%v", plane.pushes, err)
	}
	push := plane.pushes[2]
	if push.GetRunId() != active.RunID || len(push.GetRecords()) != 1 || push.GetRecords()[0].GetSeq() != 2 {
		t.Fatalf("did not resume from the original acknowledgment: %v", push)
	}
	assertBlocked()
}

func TestOfflineTerminalLocalRunRegistersBeforeUploadingEvents(t *testing.T) {
	ctx := t.Context()
	store, kernel, _ := hybridFixture(t)
	offline := seedHybridRun(t, store, "offline-done", fullSync)
	completed := time.Now().Add(-2 * time.Hour)
	offline.CompletedAt = &completed
	offline.State = pb.RunState_RUN_STATE_SUCCEEDED
	if err := store.UpsertRun(ctx, offline); err != nil {
		t.Fatal(err)
	}
	// Control plane returns NotFound until SyncLocalRun registers the run.
	plane := &hybridTestPlane{ackedSeq: 1, pushCodes: map[string]connect.Code{offline.RunID: connect.CodeNotFound}}
	server := hybridHTTPServer(t, plane)
	tunnel := NewTunnelClient(config.Config{Profile: "hybrid", ControlPlaneEndpoint: server.URL}, "machine", "", kernel, store, nil)
	reg, err := tunnel.register(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// Even if uploadLocalWAL runs before metadata sync, it must wait for initial registration
	// instead of hitting NotFound and permanently disabling the terminal stream.
	if err := uploadLocalWALOnce(ctx, tunnel, reg); err != nil || len(plane.pushes) != 0 {
		t.Fatalf("events pushed before initial run sync: pushes=%d err=%v", len(plane.pushes), err)
	}
	// Also simulate a pre-existing terminal stream already marked rejected before first ACK.
	if changed, err := store.RejectLocalEventStream(ctx, offline.StreamID, spi.LocalUploadRejectNotFound); err != nil || !changed {
		t.Fatalf("seed rejected terminal stream: changed=%v err=%v", changed, err)
	}
	if err := syncLocalSnapshotsOnce(ctx, tunnel, reg); err != nil {
		t.Fatal(err)
	}
	if len(plane.snapshots) != 1 || plane.snapshots[0].GetRun().GetRunId() != offline.RunID {
		t.Fatalf("offline run was not registered: %v", plane.snapshots)
	}
	cutoff := time.Now().Add(-time.Hour)
	runs, records, err := store.PruneExpiredTerminalRuns(ctx, cutoff, false, 10)
	if err != nil || runs != 0 || records != 0 {
		t.Fatalf("GC before event ACK: pruned %d runs and %d records, err=%v", runs, records, err)
	}
	delete(plane.pushCodes, offline.RunID)
	if err := uploadLocalWALOnce(ctx, tunnel, reg); err != nil || len(plane.pushes) != 1 {
		t.Fatalf("events did not upload after run registration: pushes=%d err=%v", len(plane.pushes), err)
	}
	if _, acked, err := store.GetStreamCursor(ctx, offline.StreamID); err != nil || acked != 1 {
		t.Fatalf("stream cursor = %d, err=%v", acked, err)
	}
	runs, records, err = store.PruneExpiredTerminalRuns(ctx, cutoff, false, 10)
	if err != nil || runs != 1 || records != 1 {
		t.Fatalf("GC after event ACK: pruned %d runs and %d records, err=%v", runs, records, err)
	}
}
