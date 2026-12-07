package transport

import (
	"context"
	"errors"
	"net/http"
	"os"
	"runtime"
	"time"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/version"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// DaemonServer exposes DaemonService over Connect + gRPC + gRPC-Web on one
// h2c HTTP/2 port and delegates exclusively to the plugin-agnostic core.Kernel.
type DaemonServer struct {
	cfg       config.Config
	machineID string
	kernel    *core.Kernel
	startedAt time.Time
}

func NewDaemonServer(cfg config.Config, machineID string, kernel *core.Kernel) *DaemonServer {
	return &DaemonServer{
		cfg:       cfg,
		machineID: machineID,
		kernel:    kernel,
		startedAt: time.Now().UTC(),
	}
}

func (s *DaemonServer) Handler() http.Handler {
	mux := http.NewServeMux()
	path, handler := agentdv1connect.NewDaemonServiceHandler(s)
	mux.Handle(path, handler)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	return h2c.NewHandler(mux, &http2.Server{})
}

func (s *DaemonServer) GetStatus(ctx context.Context, _ *connect.Request[agentdv1.GetStatusRequest]) (*connect.Response[agentdv1.GetStatusResponse], error) {
	runtimes, err := s.kernel.Runtimes().ProbeAll(ctx, agentdv1.ProbeLevel_PROBE_LEVEL_LOCAL, nil)
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	host, _ := os.Hostname()
	trust := agentdv1.TrustTier_TRUST_TIER_PERSONAL
	if s.cfg.TrustTier == "shared_isolated" {
		trust = agentdv1.TrustTier_TRUST_TIER_SHARED_ISOLATED
	}
	return connect.NewResponse(&agentdv1.GetStatusResponse{
		Machine: &agentdv1.MachineDescriptor{
			MachineId:         s.machineID,
			ProfileName:       s.cfg.Profile,
			Hostname:          host,
			Os:                runtime.GOOS,
			Arch:              runtime.GOARCH,
			AgentdVersion:     version.Version,
			TrustTier:         trust,
			Labels:            s.cfg.Labels,
			Runtimes:          runtimes,
			MaxConcurrentRuns: int32(s.cfg.MaxConcurrentRuns),
		},
		ConnectedToControlPlane: s.cfg.ControlPlaneEndpoint != "",
		ControlPlaneEndpoint:    s.cfg.ControlPlaneEndpoint,
		ActiveRunCount:          int32(s.kernel.ActiveRunCount()),
		StartedAt:               timestamppb.New(s.startedAt),
	}), nil
}

func (s *DaemonServer) ProbeRuntimes(ctx context.Context, req *connect.Request[agentdv1.ProbeRuntimesRequest]) (*connect.Response[agentdv1.ProbeRuntimesResponse], error) {
	runtimes, err := s.kernel.Runtimes().ProbeAll(ctx, req.Msg.GetLevel(), req.Msg.GetRuntimeIds())
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	return connect.NewResponse(&agentdv1.ProbeRuntimesResponse{Runtimes: runtimes}), nil
}

func (s *DaemonServer) StartRun(ctx context.Context, req *connect.Request[agentdv1.StartRunRequest]) (*connect.Response[agentdv1.StartRunResponse], error) {
	resp, err := s.kernel.StartRun(ctx, req.Msg.GetSpec(), 0)
	if err != nil {
		return nil, connect.NewError(connect.CodeFailedPrecondition, err)
	}
	return connect.NewResponse(resp), nil
}

func (s *DaemonServer) DeliverInput(ctx context.Context, req *connect.Request[agentdv1.DeliverInputRequest]) (*connect.Response[agentdv1.DeliverInputResponse], error) {
	res, err := s.kernel.DeliverInput(ctx, req.Msg.GetRunId(), req.Msg.GetCommandId(), req.Msg.GetSender(), req.Msg.GetInput())
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	return connect.NewResponse(&agentdv1.DeliverInputResponse{Result: res}), nil
}

func (s *DaemonServer) AbortRun(ctx context.Context, req *connect.Request[agentdv1.AbortRunRequest]) (*connect.Response[agentdv1.AbortRunResponse], error) {
	res, err := s.kernel.AbortRun(ctx, req.Msg.GetRunId(), req.Msg.GetCommandId(), req.Msg.GetReason())
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	return connect.NewResponse(&agentdv1.AbortRunResponse{Result: res}), nil
}

func (s *DaemonServer) WithdrawInput(_ context.Context, req *connect.Request[agentdv1.WithdrawInputRequest]) (*connect.Response[agentdv1.WithdrawInputResponse], error) {
	return connect.NewResponse(&agentdv1.WithdrawInputResponse{
		Result: &agentdv1.CommandResult{
			CommandId:   req.Msg.GetCommandId(),
			RunId:       req.Msg.GetRunId(),
			Accepted:    false,
			ProcessedAt: timestamppb.Now(),
			Failure: &agentdv1.FailureDetail{
				Code:    agentdv1.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION,
				Message: "withdraw is handled by session queue implementations",
			},
		},
	}), nil
}

func (s *DaemonServer) AnswerInteraction(_ context.Context, req *connect.Request[agentdv1.AnswerInteractionRequest]) (*connect.Response[agentdv1.AnswerInteractionResponse], error) {
	return connect.NewResponse(&agentdv1.AnswerInteractionResponse{
		Result: &agentdv1.CommandResult{
			CommandId:   req.Msg.GetCommandId(),
			RunId:       req.Msg.GetRunId(),
			Accepted:    false,
			ProcessedAt: timestamppb.Now(),
			Failure: &agentdv1.FailureDetail{
				Code:    agentdv1.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION,
				Message: "no open host interaction found for run",
			},
		},
	}), nil
}

func (s *DaemonServer) GetRun(ctx context.Context, req *connect.Request[agentdv1.GetRunRequest]) (*connect.Response[agentdv1.GetRunResponse], error) {
	resp, err := s.kernel.GetRun(ctx, req.Msg.GetRunId())
	if err != nil {
		return nil, connect.NewError(connect.CodeNotFound, err)
	}
	return connect.NewResponse(resp), nil
}

func (s *DaemonServer) SubscribeEvents(ctx context.Context, req *connect.Request[agentdv1.SubscribeEventsRequest], stream *connect.ServerStream[agentdv1.SubscribeEventsResponse]) error {
	streamID := req.Msg.GetStreamId()
	if streamID == "" && req.Msg.GetRunId() != "" {
		runInfo, err := s.kernel.GetRun(ctx, req.Msg.GetRunId())
		if err != nil {
			return connect.NewError(connect.CodeNotFound, err)
		}
		streamID = runInfo.GetStreamId()
	}
	if streamID == "" {
		return connect.NewError(connect.CodeInvalidArgument, errors.New("stream_id or run_id is required"))
	}
	return s.kernel.Subscribe(ctx, streamID, req.Msg.GetAfterSeq(), req.Msg.GetFollow(), func(rec *agentdv1.RecordEnvelope) error {
		return stream.Send(&agentdv1.SubscribeEventsResponse{Record: rec})
	})
}
