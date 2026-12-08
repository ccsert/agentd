package app

import (
	"context"
	"fmt"
	"sync"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type pluginWorkspace struct {
	spi.WorkspaceProvider
	generation *pluginGeneration
	cleaner    spi.WorkspaceCleaner
	mu         sync.Mutex
	prepared   map[string]string // session ID to path, including cleanup in progress
	operations map[string]bool   // prepare or cleanup in progress
}

func (w *pluginWorkspace) Prepare(ctx context.Context, session string, spec *pb.WorkspaceSpec) (prepared spi.PreparedWorkspace, err error) {
	if err = w.generation.acquire(false); err != nil {
		return prepared, err
	}
	defer func() {
		if w.cleaner == nil || err != nil {
			w.generation.release()
		}
	}()
	if w.cleaner == nil {
		return w.WorkspaceProvider.Prepare(ctx, session, spec)
	}
	w.mu.Lock()
	_, exists := w.prepared[session]
	if exists || w.operations[session] {
		w.mu.Unlock()
		return prepared, fmt.Errorf("workspace session %q already exists", session)
	}
	w.operations[session] = true
	w.mu.Unlock()

	prepared, err = w.WorkspaceProvider.Prepare(ctx, session, spec)
	w.mu.Lock()
	delete(w.operations, session)
	if err == nil {
		w.prepared[session] = prepared.Path
	}
	w.mu.Unlock()
	return prepared, err
}

func (w *pluginWorkspace) Cleanup(ctx context.Context, session string, prepared spi.PreparedWorkspace) error {
	w.mu.Lock()
	_, exists := w.prepared[session]
	if w.operations[session] {
		w.mu.Unlock()
		return fmt.Errorf("workspace session %q has an operation in progress", session)
	}
	if !exists {
		w.mu.Unlock()
		return nil
	}
	w.operations[session] = true
	w.mu.Unlock()

	err := w.cleaner.Cleanup(ctx, session, prepared)
	cleaned := err == nil || status.Code(err) == codes.NotFound
	w.mu.Lock()
	delete(w.operations, session)
	if cleaned {
		delete(w.prepared, session)
	}
	w.mu.Unlock()
	if cleaned {
		w.generation.release()
		return nil
	}
	return err
}

func (w *pluginWorkspace) Inspect(ctx context.Context, path string) (*pb.WorkspaceSummary, error) {
	w.mu.Lock()
	owned := false
	for _, prepared := range w.prepared {
		if prepared == path {
			owned = true
			break
		}
	}
	// Keep Cleanup from releasing the last reference before Inspect acquires one.
	err := w.generation.acquire(owned)
	w.mu.Unlock()
	if err != nil {
		return nil, err
	}
	defer w.generation.release()
	return w.WorkspaceProvider.(spi.WorkspaceInspector).Inspect(ctx, path)
}

func (w *pluginWorkspace) Diff(ctx context.Context, path string, patch bool, limit int) (*pb.GetRunDiffResponse, error) {
	return usePlugin(w.generation, false, func() (*pb.GetRunDiffResponse, error) {
		return w.WorkspaceProvider.(spi.WorkspaceDiffer).Diff(ctx, path, patch, limit)
	})
}

func (w *pluginWorkspace) CheckMerge(ctx context.Context, paths []string, base string, local bool) (*pb.CheckMergeWorkspacesResponse, error) {
	return usePlugin(w.generation, false, func() (*pb.CheckMergeWorkspacesResponse, error) {
		return w.WorkspaceProvider.(spi.WorkspaceMerger).CheckMerge(ctx, paths, base, local)
	})
}

func (w *pluginWorkspace) ApplyMerge(ctx context.Context, paths []string, expected, base string) (*pb.ApplyWorkspaceMergeResponse, error) {
	return usePlugin(w.generation, false, func() (*pb.ApplyWorkspaceMergeResponse, error) {
		return w.WorkspaceProvider.(spi.WorkspaceMergeApplier).ApplyMerge(ctx, paths, expected, base)
	})
}

func (w *pluginWorkspace) PruneOrphans(ctx context.Context, paths map[string]struct{}, older time.Duration, dryRun bool) (int64, int64, []string, error) {
	if err := w.generation.acquire(false); err != nil {
		return 0, 0, nil, err
	}
	defer w.generation.release()
	return w.WorkspaceProvider.(spi.WorkspacePruner).PruneOrphans(ctx, paths, older, dryRun)
}
