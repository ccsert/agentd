package transport

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"
)

type attachPreparingDriver struct {
	sessionRPCTestDriver
	calls atomic.Int32
}

func (d *attachPreparingDriver) OpenSession(ctx context.Context, _ spi.OpenRequest) (spi.RuntimeSession, error) {
	d.calls.Add(1)
	<-ctx.Done()
	return nil, ctx.Err()
}

type attachReceiptPlane struct {
	agentdv1connect.UnimplementedControlPlaneServiceHandler
	runtimeID string
	heartbeat chan *pb.HeartbeatRequest
	rejected  chan *pb.CommandResult
	receipt   chan *pb.AckCommandRequest
	attempts  atomic.Int32
}

func (p *attachReceiptPlane) Attach(ctx context.Context, stream *connect.BidiStream[pb.AttachRequest, pb.AttachResponse]) error {
	first, err := stream.Receive()
	if err != nil {
		return err
	}
	if first.GetHeartbeat() == nil || len(first.GetHeartbeat().GetHeldRunIds()) != 0 {
		return connect.NewError(connect.CodeInvalidArgument, errors.New("expected idle initial heartbeat"))
	}
	claim := &pb.ClaimedRun{
		Spec:  &pb.RunSpec{RunId: "preparing", RuntimeId: p.runtimeID},
		Lease: &pb.LeaseRef{RunId: "preparing", LeaseEpoch: 1},
	}
	if err := stream.Send(&pb.AttachResponse{Message: &pb.AttachResponse_AssignRun{AssignRun: claim}}); err != nil {
		return err
	}
	// A reconnected peer reuses a cancellation ID bound to an older machine.
	// The denial belongs on this stream, not in the previous machine's outbox.
	stale := &pb.CommandEnvelope{RunId: "preparing", CommandId: "other-target",
		Command: &pb.CommandEnvelope_CancelRun{CancelRun: &pb.CancelRunCommand{}}}
	if err := stream.Send(&pb.AttachResponse{Message: &pb.AttachResponse_Command{Command: stale}}); err != nil {
		return err
	}
	for {
		frame, err := stream.Receive()
		if err != nil {
			return err
		}
		if result := frame.GetCommandResult(); result != nil {
			select {
			case p.rejected <- result:
			case <-ctx.Done():
				return ctx.Err()
			}
			continue
		}
		select {
		case p.heartbeat <- frame.GetHeartbeat():
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (p *attachReceiptPlane) AckCommand(ctx context.Context, req *connect.Request[pb.AckCommandRequest]) (*connect.Response[pb.AckCommandResponse], error) {
	select {
	case p.receipt <- req.Msg:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if p.attempts.Add(1) == 1 {
		return nil, connect.NewError(connect.CodeUnavailable, errors.New("lost first acknowledgment"))
	}
	return connect.NewResponse(&pb.AckCommandResponse{Duplicate: true}), nil
}

func TestAttachConfirmsPreparingClaimAndResumesPollingAck(t *testing.T) {
	store, kernel, bus := hybridFixture(t)
	driver := &attachPreparingDriver{}
	kernel.Runtimes().MustRegister(driver)
	plane := &attachReceiptPlane{
		runtimeID: driver.ID(), heartbeat: make(chan *pb.HeartbeatRequest, 1),
		receipt: make(chan *pb.AckCommandRequest, 2), rejected: make(chan *pb.CommandResult, 1),
	}
	_, handler := agentdv1connect.NewControlPlaneServiceHandler(plane)
	server := httptest.NewUnstartedServer(handler)
	server.Config.Protocols = &http.Protocols{}
	server.Config.Protocols.SetHTTP1(true)
	server.Config.Protocols.SetUnencryptedHTTP2(true)
	server.Start()
	t.Cleanup(server.Close)

	cfg := config.Config{ControlPlaneEndpoint: server.URL, MaxConcurrentRuns: 1, HeartbeatProbeLevel: config.HeartbeatProbeLevelNone}
	tunnel := NewTunnelClient(cfg, "fixture", "", kernel, store, nil).WithEventBus(bus)
	// Set the regular heartbeat well beyond the entire test budget. Only the
	// assignment wakeup can confirm this claim while OpenSession is blocked.
	reg := &registration{machineID: "fixture", client: tunnel.unary, heartbeat: time.Minute, leaseTTL: time.Minute}
	target := tunnel.commandTarget(reg)
	result := &pb.CommandResult{CommandId: "previous", RunId: "finished", Accepted: true}
	if err := store.SaveCommandResultForAck(t.Context(), result, result.CommandId, target, 17, time.Now()); err != nil {
		t.Fatal(err)
	}

	other := tunnel.commandTarget(&registration{machineID: "retired"})
	stale := &pb.CommandResult{CommandId: "other-target", RunId: "preparing", Accepted: true}
	if err := store.SaveCommandResultForAck(t.Context(), stale, stale.CommandId, other, 1, time.Now()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	done := make(chan error, 1)
	go func() { _, err := tunnel.serveAttach(ctx, reg); done <- err }()
	defer func() {
		cancel()
		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Errorf("Attach exited: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("Attach did not drain on cancellation")
		}
		if n := plane.attempts.Load(); n != 2 {
			t.Errorf("received %d polling ACKs, want one retry", n)
		}
		if driver.calls.Load() != 1 || kernel.ActiveRunCount() != 0 {
			t.Errorf("startup calls=%d, reserved slots=%d", driver.calls.Load(), kernel.ActiveRunCount())
		}
		drain, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if err := kernel.Shutdown(drain); err != nil {
			t.Error(err)
		}
	}()

	select {
	case hb := <-plane.heartbeat:
		if !slices.Equal(hb.GetHeldRunIds(), []string{"preparing"}) || hb.GetActiveRunCount() != 1 {
			t.Fatalf("unexpected claim receipt: %v", hb)
		}
	case <-ctx.Done():
		t.Fatal("no claim receipt before the periodic heartbeat")
	}
	select {
	case denied := <-plane.rejected:
		if denied.GetAccepted() || denied.GetCommandId() != stale.CommandId || denied.GetFailure().GetCode() != pb.FailureCode_FAILURE_CODE_FENCING_REJECTED {
			t.Fatalf("unexpected result for old machine: %v", denied)
		}
	case <-ctx.Done():
		t.Fatal("old cancellation blocked the Attach session")
	}
	for range 2 {
		select {
		case ack := <-plane.receipt:
			if ack.GetMachineId() != reg.machineID || ack.GetLeaseEpoch() != 17 || !proto.Equal(ack.GetResult(), result) {
				t.Fatalf("replayed a different polling result: %v", ack)
			}
		case <-ctx.Done():
			t.Fatal("pending polling acknowledgment was not retried during Attach")
		}
	}
	waitHybrid(t, "pending receipt removed and claim still in preparation", func() bool {
		rows, err := store.ListCommandAcks(ctx, target, time.Now().Add(time.Hour), 10)
		return err == nil && len(rows) == 0 && driver.calls.Load() == 1 && kernel.ActiveRunCount() == 1
	})
	rows, err := store.ListCommandAcks(ctx, other, time.Now().Add(time.Hour), 10)
	if err != nil || len(rows) != 1 || rows[0].Failures != 0 || !proto.Equal(rows[0].Result, stale) {
		t.Fatal("old machine's polling receipt was retargeted or removed")
	}
}
