package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// minimal-control-plane is a zero-business-logic reference ControlPlaneService
// used to continuously verify that agentd's proto/v1 contract has zero leakage
// of DevForge or any other domain-specific concepts.
type minimalCP struct {
	mu       sync.RWMutex
	machines map[string]*agentdv1.MachineDescriptor
	logger   *slog.Logger
}

func (m *minimalCP) RegisterMachine(_ context.Context, req *connect.Request[agentdv1.RegisterMachineRequest]) (*connect.Response[agentdv1.RegisterMachineResponse], error) {
	desc := req.Msg.GetMachine()
	m.mu.Lock()
	m.machines[desc.GetMachineId()] = desc
	m.mu.Unlock()
	m.logger.Info("machine registered", "machine_id", desc.GetMachineId(), "profile", desc.GetProfileName(), "runtimes", len(desc.GetRuntimes()))
	return connect.NewResponse(&agentdv1.RegisterMachineResponse{
		MachineId:                desc.GetMachineId(),
		HeartbeatIntervalSeconds: 10,
		LeaseTtlSeconds:          60,
		ServerCapabilities:       []string{"claim_recovery", "fencing"},
	}), nil
}

func (m *minimalCP) Heartbeat(_ context.Context, req *connect.Request[agentdv1.HeartbeatRequest]) (*connect.Response[agentdv1.HeartbeatResponse], error) {
	m.logger.Debug("heartbeat", "machine_id", req.Msg.GetMachineId(), "held", len(req.Msg.GetHeldRunIds()))
	return connect.NewResponse(&agentdv1.HeartbeatResponse{ServerTime: timestamppb.Now()}), nil
}

func (m *minimalCP) Attach(_ context.Context, _ *connect.BidiStream[agentdv1.AttachRequest, agentdv1.AttachResponse]) error {
	return connect.NewError(connect.CodeUnimplemented, nil)
}

func (m *minimalCP) ClaimRuns(_ context.Context, _ *connect.Request[agentdv1.ClaimRunsRequest]) (*connect.Response[agentdv1.ClaimRunsResponse], error) {
	return connect.NewResponse(&agentdv1.ClaimRunsResponse{}), nil
}

func (m *minimalCP) RenewLease(_ context.Context, req *connect.Request[agentdv1.RenewLeaseRequest]) (*connect.Response[agentdv1.RenewLeaseResponse], error) {
	return connect.NewResponse(&agentdv1.RenewLeaseResponse{
		Lease: &agentdv1.LeaseRef{
			RunId:      req.Msg.GetRunId(),
			LeaseEpoch: req.Msg.GetLeaseEpoch(),
			ExpiresAt:  timestamppb.New(time.Now().Add(60 * time.Second)),
		},
	}), nil
}

func (m *minimalCP) PushEvents(_ context.Context, req *connect.Request[agentdv1.PushEventsRequest]) (*connect.Response[agentdv1.PushEventsResponse], error) {
	var acked uint64
	for _, r := range req.Msg.GetRecords() {
		if r.GetSeq() > acked {
			acked = r.GetSeq()
		}
	}
	return connect.NewResponse(&agentdv1.PushEventsResponse{AckedSeq: acked}), nil
}

func (m *minimalCP) PollCommands(_ context.Context, _ *connect.Request[agentdv1.PollCommandsRequest]) (*connect.Response[agentdv1.PollCommandsResponse], error) {
	return connect.NewResponse(&agentdv1.PollCommandsResponse{}), nil
}

func (m *minimalCP) AckCommand(_ context.Context, _ *connect.Request[agentdv1.AckCommandRequest]) (*connect.Response[agentdv1.AckCommandResponse], error) {
	return connect.NewResponse(&agentdv1.AckCommandResponse{Accepted: true}), nil
}

func (m *minimalCP) CompleteRun(_ context.Context, req *connect.Request[agentdv1.CompleteRunRequest]) (*connect.Response[agentdv1.CompleteRunResponse], error) {
	m.logger.Info("run completed", "run_id", req.Msg.GetRunId(), "state", req.Msg.GetTerminalState())
	return connect.NewResponse(&agentdv1.CompleteRunResponse{Accepted: true}), nil
}

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	addr := os.Getenv("AGENTD_CP_ADDR")
	if addr == "" {
		addr = "127.0.0.1:17430"
	}

	cp := &minimalCP{
		machines: make(map[string]*agentdv1.MachineDescriptor),
		logger:   logger,
	}
	mux := http.NewServeMux()
	path, handler := agentdv1connect.NewControlPlaneServiceHandler(cp)
	mux.Handle(path, handler)

	srv := &http.Server{
		Addr:    addr,
		Handler: h2c.NewHandler(mux, &http2.Server{}),
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}()

	logger.Info("minimal control plane listening (Connect + gRPC h2c)", "addr", addr)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		logger.Error("server exited", "err", err)
		os.Exit(1)
	}
}
