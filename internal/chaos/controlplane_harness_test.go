package chaos_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/store/sqlite"
	"agentd.dev/agentd/internal/transport"
	v1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"
)

const chaosTimeout = 12 * time.Second

type chaosPlane struct {
	agentdv1connect.UnimplementedControlPlaneServiceHandler
	leaseTTL int32
	pollOnly bool
	claim    func(context.Context, *v1.ClaimRunsRequest) (*v1.ClaimRunsResponse, error)
	attach   func(context.Context, *connect.BidiStream[v1.AttachRequest, v1.AttachResponse]) error
	push     func(*v1.PushEventsRequest) *v1.PushEventsResponse
	renew    func(*v1.RenewLeaseRequest) *v1.RenewLeaseResponse
	complete func(*v1.CompleteRunRequest) *v1.CompleteRunResponse
}

func (p *chaosPlane) RegisterMachine(_ context.Context, req *connect.Request[v1.RegisterMachineRequest]) (*connect.Response[v1.RegisterMachineResponse], error) {
	resp := &v1.RegisterMachineResponse{
		MachineId: req.Msg.GetMachine().GetMachineId(), HeartbeatIntervalSeconds: 1, LeaseTtlSeconds: p.leaseTTL,
	}
	if p.pollOnly {
		resp.ServerCapabilities = []string{"poll_only"}
	}
	return connect.NewResponse(resp), nil
}

func (*chaosPlane) Heartbeat(context.Context, *connect.Request[v1.HeartbeatRequest]) (*connect.Response[v1.HeartbeatResponse], error) {
	return connect.NewResponse(&v1.HeartbeatResponse{}), nil
}

func (p *chaosPlane) ClaimRuns(ctx context.Context, req *connect.Request[v1.ClaimRunsRequest]) (*connect.Response[v1.ClaimRunsResponse], error) {
	if p.claim == nil {
		return connect.NewResponse(&v1.ClaimRunsResponse{}), nil
	}
	resp, err := p.claim(ctx, req.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(resp), nil
}

func (p *chaosPlane) Attach(ctx context.Context, stream *connect.BidiStream[v1.AttachRequest, v1.AttachResponse]) error {
	if p.attach == nil {
		return connect.NewError(connect.CodeUnimplemented, errors.New("polling only"))
	}
	return p.attach(ctx, stream)
}

func (*chaosPlane) PollCommands(context.Context, *connect.Request[v1.PollCommandsRequest]) (*connect.Response[v1.PollCommandsResponse], error) {
	return connect.NewResponse(&v1.PollCommandsResponse{}), nil
}

func (p *chaosPlane) PushEvents(_ context.Context, req *connect.Request[v1.PushEventsRequest]) (*connect.Response[v1.PushEventsResponse], error) {
	return connect.NewResponse(p.push(req.Msg)), nil
}

func (p *chaosPlane) RenewLease(_ context.Context, req *connect.Request[v1.RenewLeaseRequest]) (*connect.Response[v1.RenewLeaseResponse], error) {
	if p.renew != nil {
		return connect.NewResponse(p.renew(req.Msg)), nil
	}
	return connect.NewResponse(renewedChaosLease(req.Msg)), nil
}

func renewedChaosLease(req *v1.RenewLeaseRequest) *v1.RenewLeaseResponse {
	return &v1.RenewLeaseResponse{Lease: &v1.LeaseRef{RunId: req.GetRunId(), LeaseEpoch: req.GetLeaseEpoch()}}
}

func (p *chaosPlane) CompleteRun(_ context.Context, req *connect.Request[v1.CompleteRunRequest]) (*connect.Response[v1.CompleteRunResponse], error) {
	return connect.NewResponse(p.complete(req.Msg)), nil
}

func serveChaosPlane(t *testing.T, plane *chaosPlane, h2 bool, wrap func(http.Handler) http.Handler) string {
	t.Helper()
	_, handler := agentdv1connect.NewControlPlaneServiceHandler(plane)
	if wrap != nil {
		handler = wrap(handler)
	}
	if !h2 {
		server := httptest.NewServer(handler)
		t.Cleanup(server.Close)
		return server.URL
	}
	server := httptest.NewUnstartedServer(handler)
	server.Config.Protocols = &http.Protocols{}
	server.Config.Protocols.SetHTTP1(true)
	server.Config.Protocols.SetUnencryptedHTTP2(true)
	server.Start()
	t.Cleanup(server.Close)
	return server.URL
}

func chaosAssignment(id string, epoch int64) *v1.ClaimedRun {
	return &v1.ClaimedRun{
		Spec:  &v1.RunSpec{RunId: id, SessionId: id + "-session", RuntimeId: "chaos-runtime"},
		Lease: &v1.LeaseRef{RunId: id, LeaseEpoch: epoch},
	}
}

type chaosDriver struct {
	machine string
	opened  chan *chaosSession
	onOpen  func(*chaosSession)
}

func (*chaosDriver) ID() string     { return "chaos-runtime" }
func (*chaosDriver) Source() string { return "test" }
func (*chaosDriver) Family() v1.ProtocolFamily {
	return v1.ProtocolFamily_PROTOCOL_FAMILY_PLUGIN
}
func (d *chaosDriver) Probe(context.Context, v1.ProbeLevel) (*v1.RuntimeDescriptor, error) {
	return &v1.RuntimeDescriptor{RuntimeId: d.ID(), Installed: true}, nil
}
func (d *chaosDriver) OpenSession(ctx context.Context, req spi.OpenRequest) (spi.RuntimeSession, error) {
	id := req.Spec.GetRunId()
	session := &chaosSession{id: id, stream: d.machine + "-" + id, events: make(chan *v1.RecordEnvelope, 512), closed: make(chan bool, 1)}
	if d.onOpen != nil {
		d.onOpen(session)
	}
	select {
	case d.opened <- session:
		return session, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

type chaosSession struct {
	id, stream string
	events     chan *v1.RecordEnvelope
	closed     chan bool
}

func (s *chaosSession) StreamID() string                             { return s.stream }
func (s *chaosSession) NativeSessionHandle() string                  { return "native-" + s.id }
func (*chaosSession) EffectiveCapabilities() *v1.RuntimeCapabilities { return nil }
func (s *chaosSession) Events() <-chan *v1.RecordEnvelope            { return s.events }
func (*chaosSession) Deliver(context.Context, string, *v1.ActorRef, *v1.DeliverInputCommand) (*v1.CommandResult, error) {
	return nil, errors.New("unexpected Deliver")
}
func (*chaosSession) Abort(context.Context, string) error { return nil }
func (*chaosSession) Withdraw(context.Context, string) error {
	return errors.New("unexpected Withdraw")
}
func (*chaosSession) AnswerInteraction(context.Context, *v1.AnswerInteractionCommand) error {
	return errors.New("unexpected AnswerInteraction")
}
func (s *chaosSession) Close(_ context.Context, force bool) v1.CleanupState {
	s.closed <- force
	return v1.CleanupState_CLEANUP_STATE_CONFIRMED
}

func (s *chaosSession) emit(first, last int) {
	for i := first; i <= last; i++ {
		s.events <- &v1.RecordEnvelope{Payload: &v1.RecordEnvelope_SemanticEvent{SemanticEvent: &v1.SemanticEvent{
			Kind: v1.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA, Text: fmt.Sprintf("record %d\n", i),
		}}}
	}
}

func (s *chaosSession) succeed() {
	s.events <- &v1.RecordEnvelope{Payload: &v1.RecordEnvelope_ControlEvent{ControlEvent: &v1.ControlEvent{
		Kind: v1.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, RunState: v1.RunState_RUN_STATE_SUCCEEDED,
	}}}
	close(s.events)
}

type chaosNode struct {
	path   string
	store  *sqlite.Store
	kernel *core.Kernel
	driver *chaosDriver
}

func openChaosNode(t *testing.T, path, machine string, onOpen func(*chaosSession)) *chaosNode {
	t.Helper()
	store, err := sqlite.Open(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	})
	driver := &chaosDriver{machine: machine, opened: make(chan *chaosSession, 16), onOpen: onOpen}
	runtimes := spi.NewRuntimeRegistry()
	runtimes.MustRegister(driver)
	kernel := core.NewKernel(runtimes, nil, store, nil)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := kernel.Shutdown(ctx); err != nil {
			t.Errorf("kernel shutdown: %v", err)
		}
	})
	return &chaosNode{path: path, store: store, kernel: kernel, driver: driver}
}

func (n *chaosNode) connect(t *testing.T, endpoint string, client ...*http.Client) {
	t.Helper()
	machine := n.driver.machine
	tunnel := transport.NewTunnelClient(config.Config{
		ControlPlaneEndpoint: endpoint, Profile: machine, MaxConcurrentRuns: 2,
	}, machine, machine, n.kernel, n.store, slog.New(slog.NewTextHandler(io.Discard, nil)), client...)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- tunnel.RunLoop(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Errorf("tunnel shutdown: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("tunnel did not shut down")
		}
	})
}

func awaitChaos[T any](t *testing.T, ch <-chan T, description string) T {
	t.Helper()
	return awaitChaosWithin(t, ch, chaosTimeout, description)
}

func awaitChaosWithin[T any](t *testing.T, ch <-chan T, timeout time.Duration, description string) T {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	defer cancel()
	select {
	case value := <-ch:
		return value
	case <-ctx.Done():
		t.Fatalf("waiting for %s: %v", description, ctx.Err())
		var zero T
		return zero
	}
}

func waitForChaos(t *testing.T, description string, condition func(context.Context) bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), chaosTimeout)
	defer cancel()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for !condition(ctx) {
		select {
		case <-ctx.Done():
			t.Fatalf("waiting for %s: %v", description, ctx.Err())
		case <-ticker.C:
		}
	}
}

// Inspect outbox status directly so pending rows in backoff cannot be mistaken
// for acknowledged or quarantined rows. The observer never writes to state.db.
func inspectChaosDB(t *testing.T, path string) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", "file:"+filepath.ToSlash(path)+"?mode=ro&_pragma=busy_timeout(1000)")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	return db
}

func outboxHasStatus(ctx context.Context, db *sql.DB, runID, want string) bool {
	var status string
	err := db.QueryRowContext(ctx, "SELECT status FROM terminal_outbox WHERE run_id = ?", runID).Scan(&status)
	return err == nil && status == want
}

func requireNoChaosLeases(t *testing.T, node *chaosNode) {
	t.Helper()
	ids, err := node.kernel.HeldRunIDs(t.Context())
	if err != nil || len(ids) != 0 || node.kernel.ActiveRunCount() != 0 {
		t.Fatalf("leases after convergence: held=%v active=%d err=%v", ids, node.kernel.ActiveRunCount(), err)
	}
}

func requireNoChaosUploads(t *testing.T, node *chaosNode) {
	t.Helper()
	streams, err := node.store.ListUnackedEventStreams(t.Context(), 10)
	if err != nil || len(streams) != 0 {
		t.Fatalf("WAL cursor still eligible for upload: %v, %v", streams, err)
	}
}

type chaosUploads struct {
	t       *testing.T
	mu      sync.Mutex
	records map[string][]*v1.RecordEnvelope
}

func newChaosUploads(t *testing.T) *chaosUploads {
	return &chaosUploads{t: t, records: make(map[string][]*v1.RecordEnvelope)}
}

func (u *chaosUploads) push(req *v1.PushEventsRequest) *v1.PushEventsResponse {
	u.mu.Lock()
	defer u.mu.Unlock()
	streamID := req.GetStreamId()
	records := req.GetRecords()
	if len(records) == 0 || len(records) > 100 {
		u.t.Errorf("stream %q: invalid batch length %d", streamID, len(records))
		return &v1.PushEventsResponse{}
	}
	stored := u.records[streamID]
	cursor, first := uint64(len(stored)), records[0].GetSeq()
	if first == 0 || first > cursor+1 {
		u.t.Errorf("stream %q: batch starts at %d after cursor %d", streamID, first, cursor)
		return &v1.PushEventsResponse{}
	}
	for i, rec := range records {
		want := first + uint64(i)
		if rec.GetStreamId() != streamID || rec.GetRunId() != req.GetRunId() || rec.GetSeq() != want {
			u.t.Errorf("stream %q: expected %s/%d, got %s/%s/%d", streamID, req.GetRunId(), want, rec.GetRunId(), rec.GetStreamId(), rec.GetSeq())
			return &v1.PushEventsResponse{}
		}
		if event := rec.GetSemanticEvent(); event != nil && event.GetText() != fmt.Sprintf("record %d\n", want) {
			u.t.Errorf("stream %q sequence %d: unexpected runtime text %q", streamID, want, event.GetText())
			return &v1.PushEventsResponse{}
		}
		if want <= cursor && !proto.Equal(stored[want-1], rec) {
			u.t.Errorf("stream %q sequence %d: persisted record changed on replay", streamID, want)
			return &v1.PushEventsResponse{}
		}
	}
	last := records[len(records)-1].GetSeq()
	if last > cursor {
		u.records[streamID] = append(stored, records[cursor+1-first:]...)
	}
	return &v1.PushEventsResponse{AckedSeq: last}
}

func (u *chaosUploads) tail(streamID string) (int, *v1.RecordEnvelope) {
	u.mu.Lock()
	defer u.mu.Unlock()
	records := u.records[streamID]
	if len(records) == 0 {
		return 0, nil
	}
	return len(records), records[len(records)-1]
}
