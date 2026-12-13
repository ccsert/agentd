package transport

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"
)

type pollCommandPlane struct {
	agentdv1connect.ControlPlaneServiceClient
	commands []*pb.CommandEnvelope
	poll     func(*pb.PollCommandsRequest) []*pb.CommandEnvelope
	ack      func(context.Context, *pb.CommandResult) error
}

func (p *pollCommandPlane) PollCommands(_ context.Context, req *connect.Request[pb.PollCommandsRequest]) (*connect.Response[pb.PollCommandsResponse], error) {
	if p.poll != nil {
		return connect.NewResponse(&pb.PollCommandsResponse{Commands: p.poll(req.Msg)}), nil
	}
	return connect.NewResponse(&pb.PollCommandsResponse{Commands: p.commands}), nil
}

func (p *pollCommandPlane) AckCommand(ctx context.Context, req *connect.Request[pb.AckCommandRequest]) (*connect.Response[pb.AckCommandResponse], error) {
	if err := p.ack(ctx, req.Msg.GetResult()); err != nil {
		return nil, err
	}
	return connect.NewResponse(&pb.AckCommandResponse{Accepted: true}), nil
}

type pollCommandDriver struct {
	sessionRPCTestDriver
	withdraw func(context.Context, string) error
}

func (d pollCommandDriver) OpenSession(_ context.Context, req spi.OpenRequest) (spi.RuntimeSession, error) {
	return &pollCommandRun{
		sessionRPCTestRun: sessionRPCTestRun{runID: req.Spec.GetRunId(), compactTestRun: compactTestRun{events: make(chan *pb.RecordEnvelope)}},
		withdraw:          d.withdraw,
	}, nil
}

type pollCommandRun struct {
	sessionRPCTestRun
	withdraw func(context.Context, string) error
}

func (r *pollCommandRun) Withdraw(ctx context.Context, id string) error {
	return r.withdraw(ctx, id)
}

func pollCommandFixture(t *testing.T, plane *pollCommandPlane, withdraw func(context.Context, string) error, runs ...string) (*TunnelClient, *registration) {
	t.Helper()
	store, kernel, _ := hybridFixture(t)
	driver := pollCommandDriver{withdraw: withdraw}
	kernel.Runtimes().MustRegister(driver)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := kernel.Shutdown(ctx); err != nil {
			t.Error(err)
		}
	})
	for _, id := range runs {
		res, err := kernel.StartRun(t.Context(), &pb.RunSpec{RunId: id, RuntimeId: driver.ID()}, 1)
		if err != nil || res.GetState() != pb.RunState_RUN_STATE_RUNNING {
			t.Fatalf("start %s: %v %v", id, res, err)
		}
	}
	return &TunnelClient{kernel: kernel, store: store}, &registration{machineID: "machine", client: plane, claims: &claimPool{}}
}

func pollWithdraw(run, id string) *pb.CommandEnvelope {
	return &pb.CommandEnvelope{RunId: run, CommandId: id, Command: &pb.CommandEnvelope_Withdraw{
		Withdraw: &pb.WithdrawCommand{InputId: id},
	}}
}

func pollOnce(ctx context.Context, tunnel *TunnelClient, reg *registration) error {
	p := newCommandPoller(tunnel, reg)
	err := p.poll(ctx)
	p.workers.Wait()
	if err != nil {
		return err
	}
	for len(p.inFlight) != 0 {
		if err := p.finish(ctx); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func TestPollCommandsKeepOtherRunsMoving(t *testing.T) {
	plane := &pollCommandPlane{commands: []*pb.CommandEnvelope{
		pollWithdraw("slow", "first"), pollWithdraw("slow", "second"), pollWithdraw("healthy", "other"),
	}}
	var firstAckDone atomic.Bool
	var executions, acks atomic.Int32
	tunnel, reg := pollCommandFixture(t, plane, func(_ context.Context, id string) error {
		if id == "second" && !firstAckDone.Load() {
			t.Error("second command ran before first acknowledgment completed")
		}
		executions.Add(1)
		return nil
	}, "slow", "healthy")

	started, release := make(chan struct{}), make(chan struct{})
	plane.ack = func(ctx context.Context, res *pb.CommandResult) error {
		if !res.GetAccepted() {
			return errors.New("command rejected")
		}
		acks.Add(1)
		switch res.GetCommandId() {
		case "first":
			close(started)
			select {
			case <-release:
				firstAckDone.Store(true)
			case <-ctx.Done():
				return errors.New("healthy run blocked behind slow acknowledgment")
			}
		case "other":
			select {
			case <-started:
				close(release)
			case <-ctx.Done():
				return ctx.Err()
			}
		case "second":
			if !firstAckDone.Load() {
				t.Error("acknowledgments reordered within a run")
			}
		}
		return nil
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if err := pollOnce(ctx, tunnel, reg); err != nil {
		t.Fatal(err)
	}
	if executions.Load() != 3 || acks.Load() != 3 {
		t.Fatalf("executions=%d acks=%d", executions.Load(), acks.Load())
	}
}

func TestPollCommandsOverlapBatches(t *testing.T) {
	slow, other := pollWithdraw("slow", "first"), pollWithdraw("healthy", "other")
	plane := &pollCommandPlane{}
	var polls int
	started := make(chan struct{})
	var executions, acks atomic.Int32
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	tunnel, reg := pollCommandFixture(t, plane, func(_ context.Context, id string) error {
		executions.Add(1)
		if id != "first" && id != "other" {
			t.Errorf("unexpected command %q", id)
		}
		return nil
	}, "slow", "healthy")
	plane.poll = func(req *pb.PollCommandsRequest) []*pb.CommandEnvelope {
		polls++
		if polls == 1 {
			if req.GetWaitSeconds() != 5 || len(req.GetActiveRunIds()) != 2 {
				t.Errorf("initial poll: %v", req)
			}
			return []*pb.CommandEnvelope{slow}
		}
		if !slices.Equal(req.GetActiveRunIds(), []string{"healthy"}) || req.GetWaitSeconds() != 0 {
			t.Errorf("poll while slow run is in flight: %v", req)
		}
		select {
		case <-started:
		case <-ctx.Done():
			return nil
		}
		// A peer ignoring the filter must not enter an in-flight run's queue.
		return []*pb.CommandEnvelope{slow, pollWithdraw("slow", "later"), other}
	}
	plane.ack = func(ctx context.Context, res *pb.CommandResult) error {
		acks.Add(1)
		if res.GetCommandId() == "first" {
			close(started)
			<-ctx.Done()
			return ctx.Err()
		}
		if res.GetCommandId() != "other" {
			t.Errorf("unexpected ack: %v", res)
		}
		cancel()
		return nil
	}
	err := tunnel.pollCommands(ctx, reg)
	if !errors.Is(err, context.Canceled) || polls != 2 || executions.Load() != 2 || acks.Load() != 2 {
		t.Fatalf("polls=%d executions=%d acks=%d err=%v", polls, executions.Load(), acks.Load(), err)
	}
}

func TestPollCommandsRetryAfterAckFailure(t *testing.T) {
	first, second := pollWithdraw("slow", "first"), pollWithdraw("slow", "second")
	plane := &pollCommandPlane{commands: []*pb.CommandEnvelope{first, second, pollWithdraw("other", "other")}}
	var firstCalls, secondCalls, otherAcks atomic.Int32
	tunnel, reg := pollCommandFixture(t, plane, func(_ context.Context, id string) error {
		switch id {
		case "first":
			firstCalls.Add(1)
		case "second":
			secondCalls.Add(1)
		}
		return nil
	}, "slow", "other")

	lost := errors.New("acknowledgment disconnected")
	var original *pb.CommandResult
	var receipts []string
	plane.ack = func(_ context.Context, res *pb.CommandResult) error {
		if res.GetRunId() == "other" {
			otherAcks.Add(1)
			return nil
		}
		receipts = append(receipts, res.GetCommandId())
		if res.GetCommandId() == "first" {
			if original == nil {
				original = proto.CloneOf(res)
				return lost
			}
			if !proto.Equal(original, res) {
				t.Errorf("redelivery changed the receipt: %v", res)
			}
		}
		return nil
	}
	if err := pollOnce(t.Context(), tunnel, reg); !errors.Is(err, lost) || otherAcks.Load() != 1 || secondCalls.Load() != 0 {
		t.Fatalf("first poll: err=%v other=%d second=%d", err, otherAcks.Load(), secondCalls.Load())
	}
	plane.commands = []*pb.CommandEnvelope{first, second}
	if err := pollOnce(t.Context(), tunnel, reg); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(receipts, []string{"first", "first", "second"}) || firstCalls.Load() != 1 || secondCalls.Load() != 1 {
		t.Fatalf("receipts=%v first executions=%d second=%d", receipts, firstCalls.Load(), secondCalls.Load())
	}
}

func TestPollCommandsBoundConcurrencyAndDrain(t *testing.T) {
	var runs []string
	plane := &pollCommandPlane{}
	for i := range pollCommandConcurrency + 3 {
		id := fmt.Sprintf("run-%d", i)
		runs = append(runs, id)
		plane.commands = append(plane.commands, pollWithdraw(id, id), pollWithdraw(id, id+"-later"))
	}
	var executions, entered, exited atomic.Int32
	tunnel, reg := pollCommandFixture(t, plane, func(context.Context, string) error {
		executions.Add(1)
		return nil
	}, runs...)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	plane.ack = func(ctx context.Context, _ *pb.CommandResult) error {
		if entered.Add(1) == pollCommandConcurrency {
			cancel()
		}
		<-ctx.Done()
		exited.Add(1)
		return ctx.Err()
	}
	err := tunnel.pollCommands(ctx, reg)
	if !errors.Is(err, context.Canceled) || executions.Load() != pollCommandConcurrency ||
		entered.Load() != pollCommandConcurrency || exited.Load() != pollCommandConcurrency {
		t.Fatalf("err=%v executed=%d entered=%d exited=%d", err, executions.Load(), entered.Load(), exited.Load())
	}
}

func TestPollCommandsStartupAndSlowExecution(t *testing.T) {
	cancelStart := &pb.CommandEnvelope{RunId: "starting", CommandId: "cancel",
		Command: &pb.CommandEnvelope_CancelRun{CancelRun: &pb.CancelRunCommand{}}}
	plane := &pollCommandPlane{commands: []*pb.CommandEnvelope{
		pollWithdraw("slow", "slow"), cancelStart, pollWithdraw("waiting", "waiting"),
	}}
	started, release := make(chan struct{}), make(chan struct{})
	var acks atomic.Int32
	tunnel, reg := pollCommandFixture(t, plane, func(ctx context.Context, id string) error {
		if id == "slow" {
			close(started)
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}, "slow", "waiting")
	reg.claims.starts = map[string]*claimStart{
		"starting": {done: make(chan struct{})},
		"waiting":  {done: make(chan struct{})},
	}
	plane.ack = func(ctx context.Context, res *pb.CommandResult) error {
		if !res.GetAccepted() {
			return errors.New("command rejected")
		}
		acks.Add(1)
		if res.GetCommandId() == "cancel" {
			select {
			case <-started:
				close(release)
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if err := pollOnce(ctx, tunnel, reg); err != nil || reg.claims.starts["starting"].cause != errClaimCancelled || acks.Load() != 2 {
		t.Fatalf("startup poll: err=%v acks=%d", err, acks.Load())
	}
	delete(reg.claims.starts, "waiting")
	plane.commands = plane.commands[2:]
	if err := pollOnce(ctx, tunnel, reg); err != nil || acks.Load() != 3 {
		t.Fatalf("redelivery: err=%v acks=%d", err, acks.Load())
	}
}
