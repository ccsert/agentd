package plugin

import (
	"context"
	"time"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (s *remoteSession) Close(ctx context.Context, force bool) agentdv1.CleanupState {
	if s.closing.CompareAndSwap(false, true) {
		s.closeRemote(ctx, force)
		return s.cleanup
	}
	select {
	case <-s.closeDone:
		return s.cleanup
	default:
	}
	select {
	case <-s.closeDone:
		return s.cleanup
	case <-ctx.Done():
		return agentdv1.CleanupState_CLEANUP_STATE_TIMEOUT
	}
}

func (s *remoteSession) closeRemote(ctx context.Context, force bool) {
	defer close(s.closeDone)
	defer s.cancel()
	closeCtx, cancelClose := context.WithTimeout(ctx, 5*time.Second)
	defer cancelClose()
	resp, err := s.rpc.ClosePluginSession(closeCtx, &agentdv1.ClosePluginSessionRequest{
		PluginSessionId: s.id,
		Force:           force,
	})
	switch {
	case err == nil:
		s.cleanup = resp.GetCleanupState()
	case closeCtx.Err() != nil || status.Code(err) == codes.DeadlineExceeded:
		s.cleanup = agentdv1.CleanupState_CLEANUP_STATE_TIMEOUT
	default:
		s.cleanup = agentdv1.CleanupState_CLEANUP_STATE_UNKNOWN
	}

	drain, cancelDrain := context.WithTimeout(ctx, 2*time.Second)
	defer cancelDrain()
	select {
	case <-s.streamDone:
		s.wg.Wait()
	case <-drain.Done():
	}
}
