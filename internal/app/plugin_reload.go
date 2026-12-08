package app

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"time"

	"agentd.dev/agentd/internal/pluginmgr"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func (s *PluginSupervisor) ReloadPlugins(ctx context.Context, req *pb.ReloadPluginsRequest) (*pb.ReloadPluginsResponse, error) {
	s.reloadMu.Lock()
	defer s.reloadMu.Unlock()

	s.cancelMu.Lock()
	select {
	case <-s.stopCh:
		s.cancelMu.Unlock()
		return nil, errors.New("plugin supervisor is stopping")
	default:
	}
	ctx, cancel := context.WithCancel(ctx)
	s.cancelReload = cancel
	s.cancelMu.Unlock()
	defer func() {
		s.cancelMu.Lock()
		s.cancelReload = nil
		s.cancelMu.Unlock()
		cancel()
	}()

	resp, err := s.reload(ctx, req, false)
	if err != nil {
		return nil, s.sanitizedError(err)
	}
	resp.Plugins, _ = s.statuses()
	return resp, nil
}

func (s *PluginSupervisor) reload(ctx context.Context, req *pb.ReloadPluginsRequest, initial bool) (*pb.ReloadPluginsResponse, error) {
	registry, err := pluginmgr.LoadRegistry(s.cfg)
	if err != nil {
		return nil, err
	}
	state, err := pluginmgr.LoadState(s.cfg)
	if err != nil {
		return nil, err
	}
	files, err := s.externalFiles()
	if err != nil {
		return nil, err
	}
	resp := &pb.ReloadPluginsResponse{}
	if len(req.GetPluginNames()) == 0 {
		if err := s.reloadDeclarations(); err != nil {
			if initial {
				return nil, err
			}
			resp.Errors = append(resp.Errors, s.scrub(err.Error()))
		}
	}
	targets := s.targets(req.GetPluginNames(), files)
	timeout := int64(req.GetDrainTimeoutSeconds())
	if timeout <= 0 {
		timeout = 30
	}
	drainTimeout := time.Duration(min(timeout, 600)) * time.Second
	for _, name := range targets {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		_, knownInstall := registry.Plugins[name]
		_, knownState := state.LastLoaded[name]
		_, knownDecision := s.decisions[name]
		_, listed := s.cfg.PluginAllowlist[name]
		known := knownInstall || knownState || knownDecision || listed || s.live[name] != nil
		if pluginmgr.PluginKindFromName(name) == pb.PluginKind_PLUGIN_KIND_UNSPECIFIED || (!known && files[name] == "") {
			resp.Errors = append(resp.Errors, s.scrub(fmt.Sprintf("unknown external plugin %q", name)))
			continue
		}
		changed, draining, err := s.reloadOne(ctx, name, files[name], state, drainTimeout)
		if err != nil {
			if initial {
				return nil, err
			}
			resp.Errors = append(resp.Errors, err.Error())
			continue
		}
		if changed {
			resp.Reloaded = append(resp.Reloaded, name)
		}
		if draining {
			resp.Draining = append(resp.Draining, name)
		}
	}
	return resp, nil
}

func (s *PluginSupervisor) externalFiles() (map[string]string, error) {
	files := make(map[string]string)
	if s.cfg.PluginsDir == "" {
		return files, nil
	}
	entries, err := os.ReadDir(s.cfg.PluginsDir)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("read plugins directory: %w", err)
	}
	for _, entry := range entries {
		name := entry.Name()
		if !entry.IsDir() && pluginmgr.PluginKindFromName(name) != pb.PluginKind_PLUGIN_KIND_UNSPECIFIED {
			files[name] = filepath.Join(s.cfg.PluginsDir, name)
		}
	}
	return files, nil
}

func (s *PluginSupervisor) targets(names []string, files map[string]string) []string {
	targets := make(map[string]bool)
	for _, name := range names {
		targets[name] = true
	}
	if len(names) == 0 {
		for name := range files {
			targets[name] = true
		}
		for name := range s.live {
			targets[name] = true
		}
		for name := range s.decisions {
			targets[name] = true
		}
	}
	return slices.Sorted(maps.Keys(targets))
}

func (s *PluginSupervisor) reloadOne(ctx context.Context, name, path string, state pluginmgr.ProfileState, timeout time.Duration) (changed, draining bool, err error) {
	old := s.live[name]
	expected, listed := s.cfg.PluginAllowlist[name]
	switch {
	case !pluginmgr.IsEnabled(state, name):
		s.decisions[name] = pluginDecision{state: pb.PluginLifecycleState_PLUGIN_LIFECYCLE_STATE_DISABLED}
	case len(s.cfg.PluginAllowlist) > 0 && !listed:
		s.decisions[name] = pluginDecision{state: pb.PluginLifecycleState_PLUGIN_LIFECYCLE_STATE_UNLISTED}
	case path == "":
		delete(s.decisions, name)
	case listed && expected == "":
		return false, false, s.loadError(name, state.LastLoaded[name], errors.New("empty sha256 allowlist entry"))
	default:
		g, schemas, err := s.stage(ctx, name, path, expected)
		if err != nil {
			return false, false, s.loadErrorWithSchemas(name, state.LastLoaded[name], schemas, err)
		}
		if err := errors.Join(ctx.Err(), s.checkRoutes(g, old)); err != nil {
			g.Close()
			return false, false, s.loadError(name, state.LastLoaded[name], err)
		}
		if err := pluginmgr.RecordLastLoaded(s.cfg, name, g.record); err != nil {
			g.Close()
			return false, false, s.loadError(name, state.LastLoaded[name], fmt.Errorf("persist plugin manifest: %w", err))
		}
		s.next++
		g.number = s.next
		s.swap(name, g)
		delete(s.decisions, name)
		if old != nil {
			draining = s.retire(old, timeout)
		}
		return true, draining, nil
	}
	if old != nil {
		s.swap(name, nil)
		return true, s.retire(old, timeout), nil
	}
	return false, false, nil
}

func (s *PluginSupervisor) checkRoutes(g, old *pluginGeneration) error {
	for id := range g.drivers {
		if _, exists := s.runtimes.Get(id); exists && (old == nil || old.drivers[id] == nil) {
			return fmt.Errorf("duplicate runtime driver ID %q", id)
		}
	}
	providers := s.workspace.Names()
	for name := range g.providers {
		if slices.Contains(providers, name) && (old == nil || old.providers[name] == nil) {
			return fmt.Errorf("duplicate workspace provider %q", name)
		}
	}
	if g.hook != nil {
		for _, hook := range s.kernel.LifecycleHooks() {
			if g.hook.Name() == hook.Name() && (old == nil || old.hook == nil || old.hook.Name() != hook.Name()) {
				return fmt.Errorf("duplicate lifecycle hook %q", hook.Name())
			}
		}
	}
	return nil
}

func (s *PluginSupervisor) swap(name string, next *pluginGeneration) {
	old := s.live[name]
	var drivers map[string]spi.RuntimeDriver
	var providers map[string]spi.WorkspaceProvider
	if next != nil {
		drivers, providers = next.drivers, next.providers
		for _, driver := range drivers {
			_ = s.runtimes.Upsert(driver) // IDs validated before committing the swap.
		}
		for _, provider := range providers {
			_ = s.workspace.Upsert(provider)
		}
		s.live[name] = next
	} else {
		delete(s.live, name)
	}
	if old != nil {
		for id := range old.drivers {
			if drivers[id] == nil {
				s.runtimes.Unregister(id)
			}
		}
		for id := range old.providers {
			if providers[id] == nil {
				s.workspace.Unregister(id)
			}
		}
	}
	if (old != nil && old.hook != nil) || (next != nil && next.hook != nil) {
		s.replaceHooks()
	}
}
