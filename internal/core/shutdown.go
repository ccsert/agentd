package core

import (
	"context"
	"errors"
	"time"
)

var ErrKernelStopping = errors.New("kernel is shutting down")

func (k *Kernel) beginStartup(ctx context.Context) (context.Context, func(), error) {
	k.admission.Lock()
	defer k.admission.Unlock()
	if k.pruning {
		return nil, nil, ErrWorkspaceMaintenance
	}
	if k.stopping {
		return nil, nil, ErrKernelStopping
	}
	ctx, cancel := context.WithCancel(ctx)
	if k.startups == nil {
		k.startups = make(map[*context.CancelFunc]struct{})
	}
	k.startups[&cancel] = struct{}{}
	k.wg.Add(1)
	return ctx, func() {
		cancel()
		k.admission.Lock()
		delete(k.startups, &cancel)
		k.admission.Unlock()
		k.wg.Done()
	}, nil
}

// Shutdown stops admission and drains tracked work up to the caller's deadline.
func (k *Kernel) Shutdown(ctx context.Context) error {
	k.admission.Lock()
	if !k.stopping {
		k.stopping = true
		k.shutdownDone = make(chan struct{})
		for _, entry := range k.preparing {
			entry.cancel()
		}
		for cancel := range k.startups {
			(*cancel)()
		}
		k.mu.RLock()
		runs := make([]*activeRun, 0, len(k.pumps))
		for ar := range k.pumps {
			runs = append(runs, ar)
			ar.stopForShutdown()
		}
		k.mu.RUnlock()
		go k.finishShutdown(runs)
	}
	done := k.shutdownDone
	k.admission.Unlock()
	select {
	case <-done:
		return errors.Join(ctx.Err(), k.shutdownErr)
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (k *Kernel) finishShutdown(runs []*activeRun) {
	for _, entry := range k.detachWarmSessions(true, true) {
		k.closeWarm(entry)
	}
	k.wg.Wait()
	closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	k.closeSandboxes(closeCtx)
	cancel()
	k.storage.snapshots.pruneSnapshotImports(time.Now(), false)
	for _, ar := range runs {
		k.shutdownErr = errors.Join(k.shutdownErr, ar.finishErr)
	}
	close(k.shutdownDone)
}
