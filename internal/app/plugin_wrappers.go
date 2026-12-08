package app

import (
	"context"
	"errors"
	"sync"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

var errPluginDraining = errors.New("plugin generation is draining or closed")

func (g *pluginGeneration) acquire(allowDraining bool) error {
	g.useMu.Lock()
	defer g.useMu.Unlock()
	if g.closed || (g.draining.Load() && !allowDraining) {
		return errPluginDraining
	}
	g.active.Add(1)
	return nil
}

func (g *pluginGeneration) release() {
	g.useMu.Lock()
	defer g.useMu.Unlock()
	if g.active.Add(-1) == 0 && g.draining.Load() {
		close(g.zeroCh)
	}
}

func (g *pluginGeneration) beginDrain() bool {
	g.useMu.Lock()
	defer g.useMu.Unlock()
	g.draining.Store(true)
	if g.active.Load() == 0 {
		close(g.zeroCh)
		return false
	}
	return true
}

func (g *pluginGeneration) Close() {
	g.useMu.Lock()
	g.closed = true
	g.useMu.Unlock()
	g.closeFn()
}

func usePlugin[T any](g *pluginGeneration, allowDraining bool, call func() (T, error)) (T, error) {
	if err := g.acquire(allowDraining); err != nil {
		var zero T
		return zero, err
	}
	defer g.release()
	return call()
}

type pluginDriver struct {
	spi.RuntimeDriver
	generation *pluginGeneration
}

func wrapDriver(g *pluginGeneration, driver spi.RuntimeDriver) spi.RuntimeDriver {
	wrapped := &pluginDriver{driver, g}
	if lister, ok := driver.(spi.SessionLister); ok {
		return &pluginListingDriver{wrapped, lister}
	}
	return wrapped
}

func (d *pluginDriver) Probe(ctx context.Context, level pb.ProbeLevel) (*pb.RuntimeDescriptor, error) {
	return usePlugin(d.generation, false, func() (*pb.RuntimeDescriptor, error) {
		return d.RuntimeDriver.Probe(ctx, level)
	})
}

func (d *pluginDriver) OpenSession(ctx context.Context, req spi.OpenRequest) (spi.RuntimeSession, error) {
	if err := d.generation.acquire(false); err != nil {
		return nil, err
	}
	session, err := d.RuntimeDriver.OpenSession(ctx, req)
	if err != nil {
		d.generation.release()
		return nil, err
	}
	wrapped := &pluginSession{RuntimeSession: session, release: d.generation.release}
	if compact, ok := session.(spi.CompactingSession); ok {
		return struct {
			*pluginSession
			spi.CompactingSession
		}{wrapped, compact}, nil
	}
	return wrapped, nil
}

type pluginListingDriver struct {
	*pluginDriver
	lister spi.SessionLister
}

func (d *pluginListingDriver) ListSessions(ctx context.Context, path string, limit int, cursor string) ([]*pb.RuntimeSessionInfo, string, error) {
	if err := d.generation.acquire(false); err != nil {
		return nil, "", err
	}
	defer d.generation.release()
	return d.lister.ListSessions(ctx, path, limit, cursor)
}

type pluginSession struct {
	spi.RuntimeSession
	release func()
	once    sync.Once
	cleanup pb.CleanupState
}

func (s *pluginSession) Close(ctx context.Context, force bool) pb.CleanupState {
	s.once.Do(func() {
		defer s.release()
		s.cleanup = s.RuntimeSession.Close(ctx, force)
	})
	return s.cleanup
}

type pluginHook struct {
	spi.LifecycleHook
	generation *pluginGeneration
}

func (h pluginHook) BeforeStartRun(ctx context.Context, req *pb.BeforeStartRunRequest) (*pb.BeforeStartRunResponse, error) {
	return usePlugin(h.generation, false, func() (*pb.BeforeStartRunResponse, error) {
		return h.LifecycleHook.BeforeStartRun(ctx, req)
	})
}

func (h pluginHook) AfterWorkspacePrepare(ctx context.Context, req *pb.AfterWorkspacePrepareRequest) (*pb.AfterWorkspacePrepareResponse, error) {
	return usePlugin(h.generation, false, func() (*pb.AfterWorkspacePrepareResponse, error) {
		return h.LifecycleHook.AfterWorkspacePrepare(ctx, req)
	})
}

func (h pluginHook) BeforeDeliverInput(ctx context.Context, req *pb.BeforeDeliverInputRequest) (*pb.BeforeDeliverInputResponse, error) {
	return usePlugin(h.generation, false, func() (*pb.BeforeDeliverInputResponse, error) {
		return h.LifecycleHook.BeforeDeliverInput(ctx, req)
	})
}

func (h pluginHook) EvaluateInteraction(ctx context.Context, req *pb.EvaluateInteractionRequest) (*pb.EvaluateInteractionResponse, error) {
	return usePlugin(h.generation, false, func() (*pb.EvaluateInteractionResponse, error) {
		return h.LifecycleHook.EvaluateInteraction(ctx, req)
	})
}

func (h pluginHook) AfterRunCompleted(ctx context.Context, req *pb.AfterRunCompletedRequest) (*pb.AfterRunCompletedResponse, error) {
	return usePlugin(h.generation, false, func() (*pb.AfterRunCompletedResponse, error) {
		return h.LifecycleHook.AfterRunCompleted(ctx, req)
	})
}
