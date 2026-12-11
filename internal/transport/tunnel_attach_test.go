package transport_test

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
)

type gatedClaimWorkspace struct {
	slowWorkspace
	release <-chan struct{}
	path    string
}

func (w *gatedClaimWorkspace) Prepare(ctx context.Context, _ string, _ *pb.WorkspaceSpec) (spi.PreparedWorkspace, error) {
	close(w.started)
	select {
	case <-w.release:
		return spi.PreparedWorkspace{Path: w.path}, nil
	case <-ctx.Done():
		return spi.PreparedWorkspace{}, ctx.Err()
	}
}

func TestAttachCommandsAreOrderedPerRunAndRejectOverload(t *testing.T) {
	const ordered = 64
	release := make(chan struct{})
	workspace := &gatedClaimWorkspace{
		slowWorkspace: slowWorkspace{started: make(chan struct{})}, release: release, path: t.TempDir(),
	}
	results := make(chan *pb.CommandResult, ordered+2)
	var connections atomic.Int32
	plane := &testPlane{
		attach: func(_ context.Context, stream *connect.BidiStream[pb.AttachRequest, pb.AttachResponse]) error {
			connections.Add(1)
			if _, err := stream.Receive(); err != nil {
				return err
			}
			assignment := &pb.AttachResponse{Message: &pb.AttachResponse_AssignRun{AssignRun: slowWorkspaceClaim("slow")}}
			if err := stream.Send(assignment); err != nil {
				return err
			}
			send := func(cmd *pb.CommandEnvelope) error {
				return stream.Send(&pb.AttachResponse{Message: &pb.AttachResponse_Command{Command: cmd}})
			}
			for n := range ordered + 1 {
				cmd := withdrawCommand("slow")
				cmd.CommandId = fmt.Sprintf("slow-%d", n)
				if n == ordered-1 {
					cmd.Command = &pb.CommandEnvelope_CancelRun{CancelRun: &pb.CancelRunCommand{ForceKill: true}}
				}
				if err := send(cmd); err != nil {
					return err
				}
			}
			if err := send(&pb.CommandEnvelope{RunId: "healthy", CommandId: "cancel-healthy",
				Command: &pb.CommandEnvelope_CancelRun{CancelRun: &pb.CancelRunCommand{ForceKill: true}},
			}); err != nil {
				return err
			}
			for {
				frame, err := stream.Receive()
				if err != nil {
					return err
				}
				if res := frame.GetCommandResult(); res != nil {
					results <- res
				}
				if frame.GetHeartbeat() != nil {
					if err := stream.Send(&pb.AttachResponse{Message: &pb.AttachResponse_Heartbeat{Heartbeat: &pb.HeartbeatResponse{}}}); err != nil {
						return err
					}
				}
			}
		},
	}
	server := servePlane(t, plane, true, nil)
	tunnel, kernel, _, driver := tunnelFixture(t, server.URL, workspace)
	claim := claimedRun("healthy")
	if _, err := kernel.StartRun(t.Context(), claim.GetSpec(), claim.GetLease().GetLeaseEpoch()); err != nil {
		t.Fatal(err)
	}
	healthy := receive(t, driver.sessions)
	runTunnel(t, tunnel)
	receive(t, workspace.started)

	deadline := time.NewTimer(time.Second)
	defer deadline.Stop()
	beforeRelease := make(map[string]*pb.CommandResult)
	for range 2 {
		select {
		case res := <-results:
			beforeRelease[res.GetCommandId()] = res
		case <-deadline.C:
			t.Fatal("healthy command or overload result blocked behind claim")
		}
	}
	if res := beforeRelease["cancel-healthy"]; !res.GetAccepted() || !healthy.forced.Load() {
		t.Fatalf("healthy run was not cancelled: %v", res)
	}
	if res := beforeRelease[fmt.Sprintf("slow-%d", ordered)]; res.GetAccepted() ||
		res.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_BUSY ||
		res.GetFailure().GetCode() != pb.FailureCode_FAILURE_CODE_RATE_LIMITED || !res.GetFailure().GetRetryable() {
		t.Fatalf("unexpected overload result: %v", res)
	}

	close(release)
	slow := receive(t, driver.sessions)
	for n := range ordered {
		res := receive(t, results)
		if !res.GetAccepted() || res.GetCommandId() != fmt.Sprintf("slow-%d", n) {
			t.Fatalf("result %d arrived out of order or failed: %v", n, res)
		}
	}
	if slow.withdraws.Load() != ordered-1 || !slow.forced.Load() || connections.Load() != 1 {
		t.Fatalf("withdrawals=%d forced=%v connections=%d", slow.withdraws.Load(), slow.forced.Load(), connections.Load())
	}
}
