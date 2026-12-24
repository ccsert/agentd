package transport

import (
	"context"
	"crypto/subtle"
	"errors"
	"math"
	"net/http"
	"os"
	"runtime"
	"strings"
	"sync"
	"time"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/version"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// DaemonServer exposes DaemonService over Connect + gRPC + gRPC-Web on one
// HTTP endpoint and delegates exclusively to the plugin-agnostic core.Kernel.
type DaemonServer struct {
	agentdv1connect.UnimplementedDaemonServiceHandler
	concurrencyMu  sync.Mutex
	cfg            config.Config
	machineID      string
	kernel         *core.Kernel
	startedAt      time.Time
	localAuthToken string
	grants         *workspaceGrants
	listenEndpoint string
	events         daemonEvents
	pluginManager  spi.PluginManager
}

func NewDaemonServer(cfg config.Config, machineID string, kernel *core.Kernel) *DaemonServer {
	return &DaemonServer{
		cfg:       cfg,
		machineID: machineID,
		kernel:    kernel,
		startedAt: time.Now().UTC(),
	}
}

// WithLocalAuthToken configures optional bearer authentication before serving.
func (s *DaemonServer) WithLocalAuthToken(token string) *DaemonServer {
	s.localAuthToken = token
	s.kernel.WithLocalAuthEnabled(token != "")
	return s
}

func (s *DaemonServer) WithListenEndpoint(endpoint string) *DaemonServer {
	s.listenEndpoint = endpoint
	return s
}

func (s *DaemonServer) Handler() http.Handler {
	mux := http.NewServeMux()
	path, handler := agentdv1connect.NewDaemonServiceHandler(s)
	handler = s.requireLocalBearer(handler)
	mux.Handle(path, handler)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	return h2c.NewHandler(mux, &http2.Server{})
}

func (s *DaemonServer) requireLocalBearer(next http.Handler) http.Handler {
	writer := connect.NewErrorWriter()
	actual := s.cfg
	actual.LocalAuth = s.localAuthToken != ""
	listenErr := actual.ValidateListen()
	if s.cfg.LocalAuth && !actual.LocalAuth {
		listenErr = errors.New("configured local authentication has no bearer token")
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if listenErr != nil {
			if writer.IsSupported(r) {
				_ = writer.Write(w, r, connect.NewError(connect.CodeFailedPrecondition, listenErr))
			} else {
				http.Error(w, "daemon listener authentication is unavailable", http.StatusForbidden)
			}
			return
		}
		auth := r.Header.Values("Authorization")
		if len(auth) == 0 && s.localAuthToken == "" && !requiresPluginBearer(r.URL.Path) {
			next.ServeHTTP(w, r)
			return
		}
		if len(auth) == 1 {
			scheme, token, _ := strings.Cut(auth[0], " ")
			if strings.EqualFold(scheme, "Bearer") && token != "" {
				if subtle.ConstantTimeCompare([]byte(token), []byte(s.localAuthToken)) == 1 {
					next.ServeHTTP(w, r)
					return
				}
				if principal, ok := s.kernel.ValidateScopedToken(token); ok {
					switch r.URL.Path {
					case agentdv1connect.DaemonServiceListSiblingRunsProcedure,
						agentdv1connect.DaemonServiceGetRunDiffProcedure,
						agentdv1connect.DaemonServiceSubscribeEventsProcedure,
						agentdv1connect.DaemonServiceDeliverInputProcedure:
						ctx, cancel, ok := s.kernel.ScopedRequestContext(r.Context(), token)
						if !ok {
							_ = writer.Write(w, r, connect.NewError(connect.CodePermissionDenied, errors.New("run token has expired")))
							return
						}
						defer cancel()
						ctx = context.WithValue(ctx, scopedPrincipalKey{}, scopedAuth{principal: principal, token: token})
						next.ServeHTTP(w, r.WithContext(ctx))
					default:
						_ = writer.Write(w, r, connect.NewError(connect.CodePermissionDenied, errors.New("RPC is outside the run token scope")))
					}
					return
				}
			}
		}
		w.Header().Set("WWW-Authenticate", "Bearer")
		if writer.IsSupported(r) {
			_ = writer.Write(w, r, connect.NewError(connect.CodeUnauthenticated, errors.New("local bearer token required")))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"code":"unauthenticated","message":"local bearer token required"}`))
	})
}

func (s *DaemonServer) GetStatus(ctx context.Context, req *connect.Request[agentdv1.GetStatusRequest]) (*connect.Response[agentdv1.GetStatusResponse], error) {
	var runtimes []*agentdv1.RuntimeDescriptor
	if req == nil || !req.Msg.GetSkipRuntimeProbe() {
		var err error
		runtimes, err = s.kernel.ProbeRuntimesWithSandboxes(ctx, agentdv1.ProbeLevel_PROBE_LEVEL_LOCAL, nil)
		if err != nil {
			return nil, connect.NewError(connect.CodeInternal, err)
		}
	}
	host, _ := os.Hostname()
	trust := agentdv1.TrustTier_TRUST_TIER_PERSONAL
	if s.cfg.TrustTier == "shared_isolated" {
		trust = agentdv1.TrustTier_TRUST_TIER_SHARED_ISOLATED
	}
	return connect.NewResponse(&agentdv1.GetStatusResponse{
		Machine: &agentdv1.MachineDescriptor{
			MachineId:         s.machineID,
			HeartbeatOnly:     s.cfg.HeartbeatOnly,
			ProfileName:       s.cfg.Profile,
			Hostname:          host,
			Os:                runtime.GOOS,
			Arch:              runtime.GOARCH,
			AgentdVersion:     version.Version,
			TrustTier:         trust,
			Labels:            s.cfg.Labels,
			Runtimes:          runtimes,
			MaxConcurrentRuns: int32(s.currentConcurrency()),
		},
		ConnectedToControlPlane: s.connectedToControlPlane(),
		ControlPlaneEndpoint:    s.cfg.ControlPlaneEndpoint,
		ActiveRunCount:          int32(s.kernel.ActiveRunCount()),
		CanSetLocalConcurrency:  s.canSetLocalConcurrency(ctx),
		StartedAt:               timestamppb.New(s.startedAt),
		ListenEndpoint:          s.listenEndpoint,
		ProcessId:               int64(os.Getpid()),
		WorkspaceGrantsEnabled:  s.grants != nil,
		LocalAuthEnabled:        new(s.localAuthToken != ""),
		HeartbeatProbeLevel:     heartbeatProbeLevel(s.cfg).Enum(),
		NodeResources:           s.kernel.NodeResources(ctx),
	}), nil
}

func withCatalogOnlyForProbe(ctx context.Context, level agentdv1.ProbeLevel, catalogOnly bool) context.Context {
	if catalogOnly && (level == agentdv1.ProbeLevel_PROBE_LEVEL_LOCAL || level == agentdv1.ProbeLevel_PROBE_LEVEL_MODELS) {
		return spi.WithCatalogOnly(ctx)
	}
	return ctx
}

func (s *DaemonServer) ProbeRuntimes(ctx context.Context, req *connect.Request[agentdv1.ProbeRuntimesRequest]) (*connect.Response[agentdv1.ProbeRuntimesResponse], error) {
	ctx = withCatalogOnlyForProbe(ctx, req.Msg.GetLevel(), req.Msg.GetCatalogOnly())
	runtimes, err := s.kernel.Runtimes().ProbeWithCache(ctx, req.Msg.GetLevel(), req.Msg.GetRuntimeIds(), req.Msg.GetMaxAgeSeconds(), nil)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	return connect.NewResponse(&agentdv1.ProbeRuntimesResponse{Runtimes: s.kernel.EnrichSandboxRuntimes(ctx, runtimes)}), nil
}

func (s *DaemonServer) StreamRuntimeProbes(ctx context.Context, req *connect.Request[agentdv1.StreamRuntimeProbesRequest], stream *connect.ServerStream[agentdv1.StreamRuntimeProbesResponse]) error {
	ctx = withCatalogOnlyForProbe(ctx, req.Msg.GetLevel(), req.Msg.GetCatalogOnly())
	_, err := s.kernel.Runtimes().ProbeWithCache(ctx, req.Msg.GetLevel(), req.Msg.GetRuntimeIds(), req.Msg.GetMaxAgeSeconds(), func(desc *agentdv1.RuntimeDescriptor, cached bool) error {
		return stream.Send(&agentdv1.StreamRuntimeProbesResponse{Runtime: desc, Cached: cached})
	})
	return err
}

func (s *DaemonServer) StartRun(ctx context.Context, req *connect.Request[agentdv1.StartRunRequest]) (*connect.Response[agentdv1.StartRunResponse], error) {
	if s.grants != nil {
		ctx = spi.WithWorkspaceSourcePolicy(ctx, s.grants.allowed)
	}
	if req.Msg.AllowPreparedProcess {
		ctx = core.WithPreparedProcess(ctx)
	}
	resp, err := s.kernel.StartRun(ctx, req.Msg.GetSpec(), 0, req.Msg.GetIdempotencyKey())
	if err != nil {
		var policy *core.PolicyError
		var startup *spi.StartupError
		switch {
		case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
			return nil, err
		case errors.Is(err, core.ErrRuntimeNotRegistered) && strings.TrimSpace(req.Msg.GetSpec().GetRuntimeId()) == "":
			return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("runtime_id is required"))
		case errors.Is(err, core.ErrInvalidSessionRequest):
			return nil, connect.NewError(connect.CodeInvalidArgument, err)
		case errors.Is(err, core.ErrForkRunIDInUse), errors.Is(err, core.ErrIdempotencyConflict):
			return nil, connect.NewError(connect.CodeAlreadyExists, err)
		case errors.Is(err, spi.ErrWorkspaceBusy), errors.As(err, &policy) && policy.Code == agentdv1.FailureCode_FAILURE_CODE_WORKSPACE_BUSY:
			return nil, connect.NewError(connect.CodeResourceExhausted, err)
		case errors.As(err, &startup) && (startup.Code == agentdv1.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION || startup.Code == agentdv1.FailureCode_FAILURE_CODE_WORKSPACE_ACCESS_DENIED):
			failure := connect.NewError(connect.CodeFailedPrecondition, err)
			if detail, detailErr := connect.NewErrorDetail(&agentdv1.FailureDetail{Code: startup.Code, Message: startup.Message}); detailErr == nil {
				failure.AddDetail(detail)
			}
			return nil, failure
		case errors.Is(err, core.ErrKernelStopping), errors.Is(err, core.ErrWorkspaceMaintenance), errors.Is(err, core.ErrRuntimeNotRegistered), errors.Is(err, core.ErrWorkspacePrecondition):
			return nil, connect.NewError(connect.CodeFailedPrecondition, err)
		case errors.As(err, &policy):
			if policy.Code == agentdv1.FailureCode_FAILURE_CODE_HOOK_REJECTED || policy.Code == agentdv1.FailureCode_FAILURE_CODE_POLICY_REJECTED {
				return nil, connect.NewError(connect.CodePermissionDenied, err)
			}
			return nil, connect.NewError(connect.CodeFailedPrecondition, err)
		default:
			return nil, connect.NewError(connect.CodeInternal, err)
		}
	}
	return connect.NewResponse(resp), nil
}

func (s *DaemonServer) DeliverInput(ctx context.Context, req *connect.Request[agentdv1.DeliverInputRequest]) (*connect.Response[agentdv1.DeliverInputResponse], error) {
	if scope, ok := requestScope(ctx); ok {
		result, err := s.kernel.DeliverScopedInput(ctx, scope.principal, req.Msg.GetRunId(), req.Msg.GetCommandId(), req.Msg.GetInput())
		if err != nil {
			return nil, workspaceRPCError(err)
		}
		return connect.NewResponse(&agentdv1.DeliverInputResponse{Result: result}), nil
	}
	res, err := s.kernel.DeliverInput(ctx, req.Msg.GetRunId(), req.Msg.GetCommandId(), req.Msg.GetSender(), req.Msg.GetInput())
	if err != nil {
		return nil, deliveryRPCError(err)
	}
	return connect.NewResponse(&agentdv1.DeliverInputResponse{Result: res}), nil
}

func deliveryRPCError(err error) error {
	var policy *core.PolicyError
	switch {
	case errors.Is(err, context.Canceled):
		return connect.NewError(connect.CodeCanceled, err)
	case errors.Is(err, context.DeadlineExceeded):
		return connect.NewError(connect.CodeDeadlineExceeded, err)
	case errors.Is(err, core.ErrInvalidSessionRequest):
		return connect.NewError(connect.CodeInvalidArgument, err)
	case errors.Is(err, core.ErrKernelStopping):
		return connect.NewError(connect.CodeFailedPrecondition, err)
	case errors.Is(err, core.ErrMaxConcurrentRuns):
		return connect.NewError(connect.CodeResourceExhausted, err)
	case errors.As(err, &policy):
		if policy.Code == agentdv1.FailureCode_FAILURE_CODE_HOOK_REJECTED || policy.Code == agentdv1.FailureCode_FAILURE_CODE_POLICY_REJECTED {
			return connect.NewError(connect.CodePermissionDenied, err)
		}
		return connect.NewError(connect.CodeFailedPrecondition, err)
	default:
		return connect.NewError(connect.CodeInternal, err)
	}
}

func (s *DaemonServer) AbortRun(ctx context.Context, req *connect.Request[agentdv1.AbortRunRequest]) (*connect.Response[agentdv1.AbortRunResponse], error) {
	res, err := s.kernel.AbortRun(ctx, req.Msg.GetRunId(), req.Msg.GetCommandId(), req.Msg.GetReason())
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	return connect.NewResponse(&agentdv1.AbortRunResponse{Result: res}), nil
}

func (s *DaemonServer) CancelRun(ctx context.Context, req *connect.Request[agentdv1.CancelRunRequest]) (*connect.Response[agentdv1.CancelRunResponse], error) {
	var (
		res *agentdv1.CommandResult
		err error
	)
	if req.Msg.GetCompleteIfIdle() && !req.Msg.GetForceKill() {
		res, err = s.kernel.CloseRun(ctx, req.Msg.GetRunId(), req.Msg.GetCommandId(), req.Msg.GetReason())
	} else {
		res, err = s.kernel.CancelRun(ctx, req.Msg.GetRunId(), req.Msg.GetCommandId(), req.Msg.GetReason(), req.Msg.GetForceKill())
	}
	if err != nil {
		return nil, deliveryRPCError(err)
	}
	return connect.NewResponse(&agentdv1.CancelRunResponse{Result: res}), nil
}

func (s *DaemonServer) WithdrawInput(ctx context.Context, req *connect.Request[agentdv1.WithdrawInputRequest]) (*connect.Response[agentdv1.WithdrawInputResponse], error) {
	res, err := s.kernel.WithdrawInput(ctx, req.Msg.GetRunId(), req.Msg.GetCommandId(), req.Msg.GetInputId())
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	return connect.NewResponse(&agentdv1.WithdrawInputResponse{Result: res}), nil
}

func (s *DaemonServer) AnswerInteraction(ctx context.Context, req *connect.Request[agentdv1.AnswerInteractionRequest]) (*connect.Response[agentdv1.AnswerInteractionResponse], error) {
	res, err := s.kernel.AnswerInteraction(ctx, req.Msg.GetRunId(), req.Msg.GetCommandId(), req.Msg.GetSender(), req.Msg.GetAnswer())
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	return connect.NewResponse(&agentdv1.AnswerInteractionResponse{Result: res}), nil
}

func (s *DaemonServer) GetRun(ctx context.Context, req *connect.Request[agentdv1.GetRunRequest]) (*connect.Response[agentdv1.GetRunResponse], error) {
	resp, err := s.kernel.GetRun(ctx, req.Msg.GetRunId())
	if err != nil {
		return nil, connect.NewError(connect.CodeNotFound, err)
	}
	if s.localAuthToken == "" {
		resp.ResolvedWorkdir = ""
	} else if _, scoped := requestScope(ctx); !scoped {
		if req.Msg.IncludeAssistantPreview {
			s.kernel.AttachAssistantPreview(resp)
		}
		if req.Msg.IncludeInputQueue {
			s.kernel.AttachInputQueue(ctx, resp)
		}
	}
	return connect.NewResponse(resp), nil
}

func (s *DaemonServer) SubscribeEvents(ctx context.Context, req *connect.Request[agentdv1.SubscribeEventsRequest], stream *connect.ServerStream[agentdv1.SubscribeEventsResponse]) error {
	if req.Msg.GetAfterSeq() > math.MaxInt64 {
		return connect.NewError(connect.CodeInvalidArgument, errors.New("record cursor exceeds SQLite integer range"))
	}
	emit := func(rec *agentdv1.RecordEnvelope) error {
		return stream.Send(&agentdv1.SubscribeEventsResponse{Record: rec})
	}
	streamID := req.Msg.GetStreamId()
	if scope, ok := requestScope(ctx); ok {
		err := s.kernel.SubscribeScoped(ctx, scope.token, req.Msg.GetRunId(), streamID, req.Msg.GetAfterSeq(), req.Msg.GetFollow(), emit)
		if err != nil {
			return workspaceRPCError(err)
		}
		return nil
	}
	streamID, err := s.kernel.ResolveSubscriptionStream(ctx, req.Msg.GetRunId(), streamID)
	if errors.Is(err, spi.ErrRunNotFound) || errors.Is(err, spi.ErrStreamNotFound) {
		return connect.NewError(connect.CodeNotFound, spi.ErrStreamNotFound)
	}
	if err != nil {
		return connect.NewError(connect.CodeInternal, err)
	}
	if streamID == "" {
		return connect.NewError(connect.CodeInvalidArgument, errors.New("stream_id or run_id is required"))
	}
	if s.localAuthToken != "" && req.Msg.Follow && req.Msg.RunId != "" && req.Msg.AfterAssistantPreviewRevision != nil {
		return s.kernel.SubscribeUntilPreview(ctx, req.Msg.RunId, streamID, req.Msg.AfterSeq, req.Msg.GetAfterAssistantPreviewRevision(), emit)
	}
	return s.kernel.Subscribe(ctx, streamID, req.Msg.GetAfterSeq(), req.Msg.GetFollow(), emit)
}
