package transport

import (
	"context"
	"errors"

	"agentd.dev/agentd/internal/config"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
)

func (s *DaemonServer) canSetLocalConcurrency(ctx context.Context) bool {
	_, scoped := requestScope(ctx)
	return !scoped && s.localAuthToken != "" && !s.connectedToControlPlane() && s.cfg.CanSetLocalConcurrency()
}

func (s *DaemonServer) currentConcurrency() int {
	if limit := s.kernel.MaxConcurrentRuns(); limit > 0 {
		return limit
	}
	return s.cfg.MaxConcurrentRuns
}

func (s *DaemonServer) SetLocalConcurrency(ctx context.Context, req *connect.Request[pb.SetLocalConcurrencyRequest]) (*connect.Response[pb.SetLocalConcurrencyResponse], error) {
	if !s.canSetLocalConcurrency(ctx) {
		return nil, connect.NewError(connect.CodePermissionDenied, errors.New("personal local operator required"))
	}
	limit, expected := int(req.Msg.MaxConcurrentRuns), int(req.Msg.ExpectedMaxConcurrentRuns)
	if limit < 1 || limit > 64 || expected < 1 {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("invalid concurrency setting"))
	}
	s.concurrencyMu.Lock()
	defer s.concurrencyMu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.currentConcurrency() != expected {
		return nil, connect.NewError(connect.CodeAborted, config.ErrConcurrencyChanged)
	}
	if err := s.cfg.SaveLocalConcurrency(expected, limit); err != nil {
		if errors.Is(err, config.ErrConcurrencyChanged) {
			return nil, connect.NewError(connect.CodeAborted, err)
		}
		return nil, connect.NewError(connect.CodeInternal, errors.New("could not save concurrency setting"))
	}
	s.kernel.SetMaxConcurrentRuns(limit)
	return connect.NewResponse(&pb.SetLocalConcurrencyResponse{
		MaxConcurrentRuns: int32(limit), ActiveRunCount: int32(s.kernel.ActiveRunCount()),
	}), nil
}
