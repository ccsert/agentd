package app

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/workspaces/docker"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

func resolveDefaultWorkspaceMode(cfg config.Config) agentdv1.WorkspaceMode {
	switch cfg.EffectiveDefaultWorkspaceMode() {
	case config.DefaultWorkspaceLocalDir:
		return agentdv1.WorkspaceMode_WORKSPACE_MODE_LOCAL_DIR
	case config.DefaultWorkspaceDocker:
		return agentdv1.WorkspaceMode_WORKSPACE_MODE_DOCKER
	default:
		return agentdv1.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE
	}
}

func buildDockerWorkspaceProvider(cfg config.Config) *docker.Provider {
	return docker.NewWithOptions(docker.Options{
		WorkspacesDir:         cfg.WorktreesDir(),
		AllowedHostRoots:      cfg.AllowedWorkspaceRoot,
		DefaultImage:          cfg.Sandbox.DefaultImage,
		AllowedImages:         cfg.Sandbox.AllowedImages,
		DefaultRuntime:        cfg.Sandbox.DefaultRuntime,
		AllowedRuntimes:       cfg.Sandbox.AllowedRuntimes,
		DefaultNetworkMode:    cfg.Sandbox.DefaultNetwork,
		AllowedNetworks:       cfg.Sandbox.AllowedNetworks,
		AllowHostGateway:      cfg.Sandbox.AllowHostGateway,
		ContainerUser:         cfg.Sandbox.ContainerUser,
		MaxMemoryMB:           cfg.Sandbox.MaxMemoryMB,
		MaxCPUs:               cfg.Sandbox.MaxCPUs,
		MaxPidsLimit:          cfg.Sandbox.MaxPidsLimit,
		DefaultMemoryMB:       cfg.Sandbox.DefaultMemoryMB,
		DefaultCPUs:           cfg.Sandbox.DefaultCPUs,
		DefaultPidsLimit:      cfg.Sandbox.DefaultPidsLimit,
		MaxSandboxContainers:  cfg.Sandbox.MaxSandboxContainers,
		DefaultSessionIdleTTL: time.Duration(cfg.Sandbox.DefaultSessionIdleTTLSeconds) * time.Second,
		ProxyEnv:              cfg.Sandbox.ProxyEnv,
		CABundlePath:          cfg.Sandbox.CABundlePath,
	})
}

func reconcileAppSandboxes(ctx context.Context, kernel *core.Kernel, logger *slog.Logger) {
	reaped, err := kernel.ReconcileSandboxes(ctx)
	if err != nil {
		logger.Warn("sandbox container reconciliation incomplete", "reaped", reaped, "error", err)
	} else if reaped > 0 {
		logger.Info("reaped orphan sandbox containers after unclean shutdown", "reaped", reaped)
	}
}

func startSandboxIdleReclaimer(ctx context.Context, kernel *core.Kernel, logger *slog.Logger) func() {
	reclaimCtx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-reclaimCtx.Done():
				return
			case <-ticker.C:
				reclaimed, err := kernel.ReclaimIdleSandboxes(reclaimCtx)
				if err != nil && reclaimCtx.Err() == nil && logger != nil {
					logger.Warn("idle sandbox reclamation failed", "error", err)
				} else if reclaimed > 0 && logger != nil {
					logger.Info("reclaimed idle sandbox containers", "count", reclaimed)
				}
			}
		}
	}()
	return func() {
		cancel()
		wg.Wait()
	}
}
