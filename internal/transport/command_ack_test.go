package transport

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/store/sqlite"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"
)

type receiptPlane struct {
	agentdv1connect.ControlPlaneServiceClient
	ack func(context.Context, *pb.AckCommandRequest) (*pb.AckCommandResponse, error)
}

func (p receiptPlane) AckCommand(ctx context.Context, r *connect.Request[pb.AckCommandRequest]) (*connect.Response[pb.AckCommandResponse], error) {
	res, err := p.ack(ctx, r.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(res), nil
}

func TestCommandAckRestartWithoutActiveRun(t *testing.T) {
	ctx := t.Context()
	file := filepath.Join(t.TempDir(), "state.db")
	open := func(endpoint string) *TunnelClient {
		st, err := sqlite.Open(ctx, file)
		if err != nil {
			t.Fatal(err)
		}
		return &TunnelClient{cfg: config.Config{ControlPlaneEndpoint: endpoint}, store: st, logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	}
	const url = "https://original.example.test/rpc"
	reg := &registration{machineID: "fixture"}
	initial := open(url)
	target := initial.commandTarget(reg)
	result := &pb.CommandResult{CommandId: "decision", RunId: "finished", Accepted: true}
	if err := initial.store.SaveCommandResultForAck(ctx, result, result.CommandId, target, 37, time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := initial.store.Close(); err != nil {
		t.Fatal(err)
	}
	// No kernel, no live run, no lease map and no prior registration. Only
	// the persisted data can supply this receipt and the original epoch.
	restored := open(url)
	t.Cleanup(func() { _ = restored.store.Close() })
	mismatch := &TunnelClient{cfg: config.Config{ControlPlaneEndpoint: "https://replacement.example.test/rpc"}}
	for _, other := range []string{mismatch.commandTarget(reg), restored.commandTarget(&registration{machineID: "replacement"})} {
		if rows, err := restored.store.ListCommandAcks(ctx, other, time.Now(), 10); err != nil || len(rows) != 0 {
			t.Fatalf("rebinding mixed deliveries: %v %v", rows, err)
		}
	}
	retry, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	var attempts int
	var mu sync.Mutex
	reg.client = receiptPlane{ack: func(_ context.Context, req *pb.AckCommandRequest) (*pb.AckCommandResponse, error) {
		mu.Lock()
		defer mu.Unlock()
		attempts++
		if req.MachineId != "fixture" || req.LeaseEpoch != 37 || !proto.Equal(req.Result, result) {
			t.Errorf("replayed another receipt %v", req)
		}
		cancel()
		return &pb.AckCommandResponse{Duplicate: true}, nil
	}}
	if err := restored.resumeCommandAcks(retry, reg); !errors.Is(err, context.Canceled) {
		t.Fatalf("worker: %v", err)
	}
	if rows, err := restored.store.ListCommandAcks(ctx, target, time.Now().Add(time.Hour), 10); err != nil || len(rows) != 0 || attempts != 1 {
		t.Fatalf("ack cleanup: %v, attempts %d, %v", rows, attempts, err)
	}
	if old, found, err := restored.store.GetCommandResult(ctx, result.CommandId); err != nil || !found || !proto.Equal(old, result) {
		t.Fatalf("lost original receipt: %v %v", old, err)
	}
}

func TestAckOutcomesKeepOnlyRetryableWork(t *testing.T) {
	const target = "scope"
	for _, tc := range []struct {
		name    string
		res     *pb.AckCommandResponse
		err     error
		pending bool
	}{
		{"accepted", &pb.AckCommandResponse{Accepted: true}, nil, false},
		{"duplicate", &pb.AckCommandResponse{Duplicate: true}, nil, false},
		{"fenced", &pb.AckCommandResponse{Fenced: true}, nil, false},
		{"not acknowledged", &pb.AckCommandResponse{}, nil, true},
		{"connection lost", nil, connect.NewError(connect.CodeUnavailable, errors.New("temporary")), true},
		{"invalid", nil, connect.NewError(connect.CodeInvalidArgument, errors.New("invalid")), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			store, _, _ := hybridFixture(t)
			tunnel := &TunnelClient{store: store}
			reg := &registration{machineID: "machine", client: receiptPlane{ack: func(_ context.Context, _ *pb.AckCommandRequest) (*pb.AckCommandResponse, error) {
				return tc.res, tc.err
			}}}
			msg := &pb.CommandResult{CommandId: "ack", RunId: "run", Accepted: true}
			if err := store.SaveCommandResultForAck(ctx, msg, "ack", target, 9, time.Now()); err != nil {
				t.Fatal(err)
			}
			item := spi.CommandAck{Key: spi.CommandReceiptKey("ack"), LeaseEpoch: 9, Result: msg}
			start := time.Now()
			err := tunnel.sendCommandAck(ctx, reg, target, item)
			if tc.pending && tc.err != nil && !errors.Is(err, tc.err) {
				t.Fatal("lost transport failure")
			}
			if rows, err := store.ListCommandAcks(ctx, target, start, 10); err != nil || len(rows) != 0 {
				t.Fatalf("retry did not back off: %v %v", rows, err)
			}
			rows, err := store.ListCommandAcks(ctx, target, start.Add(time.Minute), 10)
			if err != nil || tc.pending && (len(rows) != 1 || rows[0].Failures != 1) || !tc.pending && len(rows) != 0 {
				t.Fatalf("pending: %v %v", rows, err)
			}
		})
	}
}

func TestProvisionalCancelDoesNotSuppressFinalCancellation(t *testing.T) {
	const id = "starting"
	cmd := &pb.CommandEnvelope{CommandId: "cancel", RunId: id, Command: &pb.CommandEnvelope_CancelRun{CancelRun: &pb.CancelRunCommand{}}}
	plane := &pollCommandPlane{commands: []*pb.CommandEnvelope{cmd}}
	tunnel, reg := pollCommandFixture(t, plane, nil)
	reg.claims.starts = map[string]*claimStart{id: {done: make(chan struct{}), epoch: 19}}
	var epoch int64
	reg.client = receiptPlane{ack: func(_ context.Context, r *pb.AckCommandRequest) (*pb.AckCommandResponse, error) {
		epoch = r.LeaseEpoch
		return &pb.AckCommandResponse{Accepted: true}, nil
	}}
	if err := tunnel.processPolledRun(t.Context(), reg, plane.commands); err != nil || epoch != 19 {
		t.Fatalf("provisional receipt epoch=%d err=%v", epoch, err)
	}
	if _, found, err := tunnel.store.GetCommandResult(t.Context(), cmd.CommandId); err != nil || found {
		t.Fatalf("provisional answer reached command dedup %v", err)
	}
}
