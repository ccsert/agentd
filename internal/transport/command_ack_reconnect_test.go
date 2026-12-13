package transport

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"
)

type lostPollingAckPlane struct {
	agentdv1connect.UnimplementedControlPlaneServiceHandler
	calls         atomic.Int32
	first, latest atomic.Pointer[pb.AckCommandRequest]
}

func (p *lostPollingAckPlane) PollCommands(_ context.Context, _ *connect.Request[pb.PollCommandsRequest]) (*connect.Response[pb.PollCommandsResponse], error) {
	return connect.NewResponse(&pb.PollCommandsResponse{Commands: []*pb.CommandEnvelope{pollWithdraw("active", "original-command")}}), nil
}

func (p *lostPollingAckPlane) AckCommand(_ context.Context, r *connect.Request[pb.AckCommandRequest]) (*connect.Response[pb.AckCommandResponse], error) {
	if p.calls.Add(1) == 1 {
		p.first.Store(proto.CloneOf(r.Msg))
		// The server read the original receipt, but its response never made
		// it back over the network. A reconnect redelivers the command.
		panic(http.ErrAbortHandler)
	}
	p.latest.Store(proto.CloneOf(r.Msg))
	return connect.NewResponse(&pb.AckCommandResponse{Fenced: r.Msg.GetLeaseEpoch() == 1, Accepted: r.Msg.GetLeaseEpoch() == 2}), nil
}

func TestPolledRedeliveryRetainsLeaseAfterAckDisconnect(t *testing.T) {
	plane := new(lostPollingAckPlane)
	server := hybridHTTPServer(t, plane)
	var executions atomic.Int32
	tunnel, reg := pollCommandFixture(t, nil, func(_ context.Context, _ string) error {
		executions.Add(1)
		return nil
	}, "active")
	tunnel.cfg.ControlPlaneEndpoint = server.URL
	reg.client = agentdv1connect.NewControlPlaneServiceClient(server.Client(), server.URL)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if err := pollOnce(ctx, tunnel, reg); err == nil || plane.first.Load().GetLeaseEpoch() != 1 {
		t.Fatalf("expected a lost acknowledgment for epoch 1, got %v", err)
	}
	pending := func() int {
		t.Helper()
		rows, err := tunnel.store.ListCommandAcks(ctx, tunnel.commandTarget(reg), time.Now().Add(time.Hour), 50)
		if err != nil {
			t.Fatal(err)
		}
		return len(rows)
	}
	if pending() != 1 {
		t.Fatal("missing pending receipt after disconnect")
	}
	if err := tunnel.kernel.UpdateLeaseEpoch(ctx, "active", 1, 2); err != nil {
		t.Fatal(err)
	}
	// The first replay settles the outbox with a fenced response. A later
	// duplicate must retain the same binding without recreating the outbox.
	for attempt := int32(2); attempt <= 3; attempt++ {
		if err := pollOnce(ctx, tunnel, reg); err != nil {
			t.Fatal(err)
		}
		got := plane.latest.Load()
		if plane.calls.Load() != attempt || !proto.Equal(plane.first.Load(), got) || executions.Load() != 1 || pending() != 0 {
			t.Fatalf("attempt=%d, initial epoch=%d, replay epoch=%d, executions=%d, pending after response=%d", attempt, plane.first.Load().GetLeaseEpoch(), got.GetLeaseEpoch(), executions.Load(), pending())
		}
	}
}

func TestReplayBindingMismatchLeavesOtherCommandsAndReceiptIntact(t *testing.T) {
	for _, which := range []string{"machine", "endpoint", "run"} {
		t.Run(which, func(t *testing.T) {
			var executions []string
			tunnel, reg := pollCommandFixture(t, nil, func(_ context.Context, id string) error {
				executions = append(executions, id)
				return nil
			}, "active")
			const id = "dup"
			original := &pb.CommandResult{RunId: "active", CommandId: id, Accepted: true, DeliveryStatus: pb.DeliveryStatus_DELIVERY_STATUS_STARTED}
			if which == "run" {
				original.RunId = "old"
			}
			target := tunnel.commandTarget(reg)
			ctx := t.Context()
			if err := tunnel.store.SaveCommandResultForAck(ctx, original, id, target, 1, time.Now()); err != nil {
				t.Fatal(err)
			}
			switch which {
			case "machine":
				reg.machineID = "replacement"
			case "endpoint":
				tunnel.cfg.ControlPlaneEndpoint = "https://replacement.example.invalid"
			}
			var responses []*pb.CommandResult
			reg.client = receiptPlane{ack: func(_ context.Context, r *pb.AckCommandRequest) (*pb.AckCommandResponse, error) {
				responses = append(responses, r.Result)
				if r.Result.GetCommandId() == id {
					return nil, connect.NewError(connect.CodePermissionDenied, errors.New("another target"))
				}
				return &pb.AckCommandResponse{Accepted: true}, nil
			}}
			commands := []*pb.CommandEnvelope{pollWithdraw("active", id), pollWithdraw("active", "new")}
			if err := tunnel.processPolledRun(ctx, reg, commands); err != nil {
				t.Fatal(err)
			}
			if len(executions) != 1 || executions[0] != "new" || len(responses) != 2 || !responses[1].GetAccepted() {
				t.Fatalf("unrelated command interrupted: calls=%v results=%v", executions, responses)
			}
			rejection := responses[0]
			if rejection.GetAccepted() || rejection.GetRunId() != "active" || rejection.GetCommandId() != id ||
				rejection.GetFailure().GetCode() != pb.FailureCode_FAILURE_CODE_FENCING_REJECTED {
				t.Fatalf("returned unrelated receipt: %v", rejection)
			}
			rows, err := tunnel.store.ListCommandAcks(ctx, target, time.Now().Add(time.Hour), 5)
			if err != nil || len(rows) != 1 || rows[0].Failures != 0 || !proto.Equal(rows[0].Result, original) {
				t.Fatalf("modified original outbox: %v, %v", rows, err)
			}
		})
	}
}

// Force both Run workers to observe a missing binding before the kernel
// chooses which Run owns the ID. The loser must return a scoped failure
// without stopping polling or overwriting the first result.
type concurrentReceiptLookup struct {
	spi.Store
	wait chan struct{}
	read atomic.Int32
}

func (s *concurrentReceiptLookup) GetCommandAck(ctx context.Context, key string) (string, spi.CommandAck, bool, error) {
	target, ack, found, err := s.Store.GetCommandAck(ctx, key)
	if s.read.Add(1) == 2 {
		close(s.wait)
	}
	select {
	case <-ctx.Done():
		return "", spi.CommandAck{}, false, ctx.Err()
	case <-s.wait:
		return target, ack, found, err
	}
}

func TestConcurrentPolledCommandCollision(t *testing.T) {
	plane := &pollCommandPlane{commands: []*pb.CommandEnvelope{pollWithdraw("one", "shared"), pollWithdraw("two", "shared")}}
	var executions atomic.Int32
	tunnel, reg := pollCommandFixture(t, plane, func(context.Context, string) error { executions.Add(1); return nil }, "one", "two")
	tunnel.store = &concurrentReceiptLookup{Store: tunnel.store, wait: make(chan struct{})}
	responses := make(chan *pb.CommandResult, 2)
	plane.ack = func(ctx context.Context, result *pb.CommandResult) error {
		select {
		case responses <- result:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := pollOnce(ctx, tunnel, reg); err != nil {
		t.Fatal(err)
	}
	if executions.Load() != 1 || len(responses) != 2 {
		t.Fatalf("executions=%d responses=%d", executions.Load(), len(responses))
	}
	first, second := <-responses, <-responses
	if !first.GetAccepted() {
		first, second = second, first
	}
	if !first.GetAccepted() || second.GetAccepted() || first.GetRunId() == second.GetRunId() ||
		second.GetFailure().GetCode() != pb.FailureCode_FAILURE_CODE_FENCING_REJECTED {
		t.Fatalf("invalid results: %v %v", first, second)
	}
	result, found, err := tunnel.store.GetCommandResult(ctx, "shared")
	if err != nil || !found || !proto.Equal(result, first) {
		t.Fatalf("lost winner: %v %v", result, err)
	}
}

func TestPolledCancellationReplayedDuringNewClaim(t *testing.T) {
	const runID, commandID = "active", "cancel-before-reconnect"
	tunnel, reg := pollCommandFixture(t, nil, nil, runID)
	result := &pb.CommandResult{CommandId: commandID, RunId: runID, Accepted: true}
	target := tunnel.commandTarget(reg)
	ctx := t.Context()
	if err := tunnel.store.SaveCommandResultForAck(ctx, result, commandID, target, 1, time.Now()); err != nil {
		t.Fatal(err)
	}
	// The replacement is preparing, before its lease reaches the runs table.
	claim := &claimStart{epoch: 2, done: make(chan struct{})}
	reg.claims.starts = map[string]*claimStart{runID: claim}
	cmd := &pb.CommandEnvelope{CommandId: commandID, RunId: runID, Command: &pb.CommandEnvelope_CancelRun{CancelRun: &pb.CancelRunCommand{}}}
	var got *pb.CommandResult
	call, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	err := tunnel.runAttachCommand(call, reg, attachCommand{cmd: cmd, interruptStartup: true}, func(r *pb.CommandResult) error { got = r; return nil })
	if err != nil || got.GetFailure().GetCode() != pb.FailureCode_FAILURE_CODE_FENCING_REJECTED || claim.cause != nil {
		t.Fatalf("new claim exposed a stale Attach result or was stopped: got=%v stop=%v err=%v", got, claim.cause, err)
	}
	reg.client = receiptPlane{ack: func(_ context.Context, r *pb.AckCommandRequest) (*pb.AckCommandResponse, error) {
		if r.LeaseEpoch != 1 || !proto.Equal(r.Result, result) {
			t.Fatalf("incorrect epoch or receipt: %v", r)
		}
		return &pb.AckCommandResponse{Fenced: true}, nil
	}}
	if err := tunnel.processPolledRun(call, reg, []*pb.CommandEnvelope{cmd}); err != nil || claim.cause != nil {
		t.Fatalf("old cancellation was applied to the next claim: %v %v", err, claim.cause)
	}
}
