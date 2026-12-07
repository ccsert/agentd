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

type daemonEvents struct {
	once      sync.Once
	wired     atomic.Bool
	connected atomic.Bool

	mu       sync.Mutex
	watchers map[chan spi.Event]struct{}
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
	for ch := range e.watchers {
		select {
		case ch <- event:
		default:
			// End a slow watch rather than blocking the kernel or hiding a gap.
			delete(e.watchers, ch)
			close(ch)
		}
	}
}

func (s *DaemonServer) WatchDaemonEvents(ctx context.Context, _ *connect.Request[agentdv1.WatchDaemonEventsRequest], stream *connect.ServerStream[agentdv1.WatchDaemonEventsResponse]) error {
	if !s.events.wired.Load() {
		return connect.NewError(connect.CodeFailedPrecondition, errors.New("daemon event bus is unavailable"))
	}
	ch := make(chan spi.Event, 32)
	s.events.mu.Lock()
	if s.events.watchers == nil {
		s.events.watchers = make(map[chan spi.Event]struct{})
	}
	s.events.watchers[ch] = struct{}{}
	s.events.mu.Unlock()
	defer func() {
		s.events.mu.Lock()
		delete(s.events.watchers, ch)
		s.events.mu.Unlock()
	}()
	// Flush headers once registered so clients can open a watch on an idle daemon.
	if err := stream.Send(nil); err != nil {
		return err
	}
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case event, ok := <-ch:
			if !ok {
				return connect.NewError(connect.CodeResourceExhausted, errors.New("daemon event watch fell behind"))
			}
			if err := stream.Send(&agentdv1.WatchDaemonEventsResponse{Event: s.daemonEvent(ctx, event)}); err != nil {
				return err
			}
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
