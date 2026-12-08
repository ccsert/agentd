package transport

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"

	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func (s *DaemonServer) ListRuns(ctx context.Context, req *connect.Request[agentdv1.ListRunsRequest]) (*connect.Response[agentdv1.ListRunsResponse], error) {
	page, err := s.kernel.ListRuns(ctx, req.Msg)
	if err != nil {
		// The kernel currently reports malformed cursors with these two messages.
		switch err.Error() {
		case "invalid run list cursor", "invalid timestamp in run list cursor":
			return nil, connect.NewError(connect.CodeInvalidArgument, err)
		default:
			return nil, connect.NewError(connect.CodeInternal, err)
		}
	}
	return connect.NewResponse(page), nil
}

func (s *DaemonServer) SetRunCollaboration(ctx context.Context, req *connect.Request[agentdv1.SetRunCollaborationRequest]) (*connect.Response[agentdv1.SetRunCollaborationResponse], error) {
	run, err := s.kernel.SetRunCollaboration(ctx, req.Msg.GetRunId(), req.Msg.GetCollaborationMode())
	if err != nil {
		var policy *core.PolicyError
		switch {
		case errors.Is(err, spi.ErrRunNotFound):
			return nil, connect.NewError(connect.CodeNotFound, err)
		case errors.As(err, &policy):
			return nil, connect.NewError(connect.CodeFailedPrecondition, policy)
		default:
			return nil, connect.NewError(connect.CodeInternal, err)
		}
	}
	return connect.NewResponse(&agentdv1.SetRunCollaborationResponse{Run: run}), nil
}

func (s *DaemonServer) GetEffectiveCapabilities(context.Context, *connect.Request[agentdv1.GetEffectiveCapabilitiesRequest]) (*connect.Response[agentdv1.GetEffectiveCapabilitiesResponse], error) {
	return connect.NewResponse(s.kernel.GetEffectiveCapabilities()), nil
}

func (s *DaemonServer) CompactRun(ctx context.Context, req *connect.Request[agentdv1.CompactRunRequest]) (*connect.Response[agentdv1.CompactRunResponse], error) {
	runID := req.Msg.GetRunId()
	if strings.TrimSpace(runID) == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("run_id is required"))
	}
	if _, err := s.kernel.GetRunSummary(ctx, runID); err != nil {
		if errors.Is(err, spi.ErrRunNotFound) {
			return nil, connect.NewError(connect.CodeInvalidArgument, err)
		}
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	res, err := s.kernel.CompactRun(ctx, runID, req.Msg.GetCommandId(), req.Msg.GetInstructions())
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	return connect.NewResponse(&agentdv1.CompactRunResponse{Result: res}), nil
}

func (s *DaemonServer) ListRuntimeSessions(ctx context.Context, req *connect.Request[agentdv1.ListRuntimeSessionsRequest]) (*connect.Response[agentdv1.ListRuntimeSessionsResponse], error) {
	page, err := s.kernel.ListRuntimeSessions(ctx, req.Msg)
	if err != nil {
		var policy *core.PolicyError
		switch {
		case errors.Is(err, core.ErrInvalidSessionRequest):
			return nil, connect.NewError(connect.CodeInvalidArgument, err)
		case errors.Is(err, core.ErrRuntimeNotRegistered):
			return nil, connect.NewError(connect.CodeFailedPrecondition, err)
		case errors.As(err, &policy) && policy.Code == agentdv1.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION:
			return nil, connect.NewError(connect.CodeUnimplemented, policy)
		default:
			return nil, err
		}
	}
	return connect.NewResponse(page), nil
}

func (s *DaemonServer) ForkRun(ctx context.Context, req *connect.Request[agentdv1.ForkRunRequest]) (*connect.Response[agentdv1.ForkRunResponse], error) {
	fork, err := s.kernel.ForkRun(ctx, req.Msg.GetSourceRunId(), req.Msg.GetOverrideSpec(), req.Msg.GetIdempotencyKey())
	if err != nil {
		var policy *core.PolicyError
		switch {
		case errors.Is(err, core.ErrInvalidSessionRequest):
			return nil, connect.NewError(connect.CodeInvalidArgument, err)
		case errors.Is(err, spi.ErrRunNotFound):
			return nil, connect.NewError(connect.CodeNotFound, err)
		case errors.Is(err, core.ErrForkRunIDInUse), errors.Is(err, core.ErrIdempotencyConflict):
			return nil, connect.NewError(connect.CodeAlreadyExists, err)
		case errors.Is(err, core.ErrRuntimeNotRegistered):
			return nil, connect.NewError(connect.CodeFailedPrecondition, err)
		case errors.As(err, &policy):
			if policy.Code == agentdv1.FailureCode_FAILURE_CODE_POLICY_REJECTED || policy.Code == agentdv1.FailureCode_FAILURE_CODE_HOOK_REJECTED {
				return nil, connect.NewError(connect.CodePermissionDenied, policy)
			}
			return nil, connect.NewError(connect.CodeFailedPrecondition, policy)
		default:
			return nil, err
		}
	}
	return connect.NewResponse(fork), nil
}

type daemonEvents struct {
	once      sync.Once
	wired     atomic.Bool
	connected atomic.Bool

	mu       sync.Mutex
	seq      uint64
	history  [daemonEventHistory]spi.Event
	watchers int
	changed  chan struct{}
}

// WithEventBus wires a single lifetime subscription before serving the daemon.
func (s *DaemonServer) WithEventBus(bus spi.EventBus) *DaemonServer {
	if bus != nil {
		s.events.once.Do(func() {
			bus.Subscribe(s.events.publish)
			s.events.wired.Store(true)
		})
	}
	return s
}

func (s *DaemonServer) connectedToControlPlane() bool {
	if s.events.wired.Load() {
		return s.events.connected.Load()
	}
	return s.cfg.ControlPlaneEndpoint != ""
}

func (e *daemonEvents) publish(_ context.Context, event spi.Event) {
	if daemonEventKind(event.Kind) == agentdv1.DaemonEventKind_DAEMON_EVENT_KIND_UNSPECIFIED {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if event.Kind == spi.EventControlPlaneStateChanged {
		e.connected.Store(event.ConnectedToControlPlane)
	}
	e.seq++
	e.history[(e.seq-1)%daemonEventHistory] = event
	if e.changed != nil {
		close(e.changed)
	}
	e.changed = make(chan struct{})
}

const daemonEventHistory = 512

func (s *DaemonServer) WatchDaemonEvents(ctx context.Context, req *connect.Request[agentdv1.WatchDaemonEventsRequest], stream *connect.ServerStream[agentdv1.WatchDaemonEventsResponse]) error {
	if !s.events.wired.Load() {
		return connect.NewError(connect.CodeFailedPrecondition, errors.New("daemon event bus is unavailable"))
	}
	e := &s.events
	cursor := req.Msg.GetAfterSeq()
	e.mu.Lock()
	e.watchers++
	if cursor == 0 {
		cursor = e.seq
	}
	e.mu.Unlock()
	defer func() { e.mu.Lock(); e.watchers--; e.mu.Unlock() }()
	if err := stream.Send(nil); err != nil {
		return err
	}
	for {
		e.mu.Lock()
		latest := e.seq
		if cursor > latest || latest-cursor > daemonEventHistory {
			e.mu.Unlock()
			return stream.Send(&agentdv1.WatchDaemonEventsResponse{Event: &agentdv1.DaemonEvent{Seq: latest, ResyncRequired: true}})
		}
		if cursor < latest {
			event := e.history[cursor%daemonEventHistory]
			cursor++
			e.mu.Unlock()
			msg := s.daemonEvent(ctx, event)
			msg.Seq = cursor
			if err := stream.Send(&agentdv1.WatchDaemonEventsResponse{Event: msg}); err != nil {
				return err
			}
			continue
		}
		if e.changed == nil {
			e.changed = make(chan struct{})
		}
		changed := e.changed
		e.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-changed:
		}
	}
}

func (s *DaemonServer) daemonEvent(ctx context.Context, event spi.Event) *agentdv1.DaemonEvent {
	msg := &agentdv1.DaemonEvent{
		Kind: daemonEventKind(event.Kind), CapabilityBundleVersion: event.CapabilityBundleVersion,
		ConnectedToControlPlane: event.ConnectedToControlPlane,
	}
	if event.OccurredAt.IsZero() {
		msg.OccurredAt = timestamppb.Now()
	} else {
		msg.OccurredAt = timestamppb.New(event.OccurredAt)
	}
	switch event.Kind {
	case spi.EventRunStarted, spi.EventRunCompleted, spi.EventCollaborationUpdated:
		msg.Run, _ = s.kernel.GetRunSummary(ctx, event.RunID)
		if msg.Run != nil && event.Kind == spi.EventCollaborationUpdated {
			msg.Run.CollaborationMode = event.CollaborationMode
		}
	}
	return msg
}

func daemonEventKind(kind spi.EventKind) agentdv1.DaemonEventKind {
	switch kind {
	case spi.EventPluginReloaded:
		return agentdv1.DaemonEventKind_DAEMON_EVENT_KIND_PLUGIN_RELOADED
	case spi.EventRunStarted:
		return agentdv1.DaemonEventKind_DAEMON_EVENT_KIND_RUN_STARTED
	case spi.EventRunCompleted:
		return agentdv1.DaemonEventKind_DAEMON_EVENT_KIND_RUN_COMPLETED
	case spi.EventCollaborationUpdated:
		return agentdv1.DaemonEventKind_DAEMON_EVENT_KIND_COLLABORATION_UPDATED
	case spi.EventCapabilityBundleUpdated:
		return agentdv1.DaemonEventKind_DAEMON_EVENT_KIND_CAPABILITY_BUNDLE_UPDATED
	case spi.EventControlPlaneStateChanged:
		return agentdv1.DaemonEventKind_DAEMON_EVENT_KIND_CONTROL_PLANE_STATE_CHANGED
	default:
		return agentdv1.DaemonEventKind_DAEMON_EVENT_KIND_UNSPECIFIED
	}
}
