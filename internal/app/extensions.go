package app

import (
	"context"
	"fmt"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/hooks"
	"agentd.dev/agentd/internal/runtimes/acp"
	"agentd.dev/agentd/internal/spi"
	wsplugin "agentd.dev/agentd/internal/workspaces/plugin"
)

// BuildWorkspacePlugins registers built-in and external workspace providers.
func BuildWorkspacePlugins(ctx context.Context, cfg config.Config) (*spi.WorkspaceRegistry, []*wsplugin.LoadedPlugin, error) {
	reg := BuildWorkspaces(cfg)
	plugins, err := wsplugin.DiscoverAndLoad(ctx, cfg.PluginsDir, cfg.PluginAllowlist)
	if err != nil {
		closePlugins(plugins)
		return nil, nil, err
	}
	for _, plugin := range plugins {
		for _, provider := range plugin.Providers {
			if err := reg.Register(provider); err != nil {
				closePlugins(plugins)
				return nil, nil, err
			}
		}
	}
	return reg, plugins, nil
}

// BuildLifecycleHooks loads declarative hooks and external hook plugins.
func BuildLifecycleHooks(ctx context.Context, cfg config.Config) ([]spi.LifecycleHook, []*hooks.LoadedPlugin, error) {
	all, err := declarativeHooks(cfg)
	if err != nil {
		return nil, nil, err
	}
	plugins, err := hooks.DiscoverAndLoad(ctx, cfg.PluginsDir, cfg.PluginAllowlist)
	if err != nil {
		closePlugins(plugins)
		return nil, nil, err
	}
	for _, plugin := range plugins {
		all = append(all, plugin.Hook)
	}
	names := make(map[string]struct{}, len(all))
	for _, hook := range all {
		if _, exists := names[hook.Name()]; exists {
			closePlugins(plugins)
			return nil, nil, fmt.Errorf("duplicate lifecycle hook %q", hook.Name())
		}
		names[hook.Name()] = struct{}{}
	}
	return spi.SortLifecycleHooks(all), plugins, nil
}

func declarativeDrivers(cfg config.Config) (map[string]spi.RuntimeDriver, error) {
	manifests, err := config.LoadRuntimeManifests(cfg.RuntimesDir)
	if err != nil {
		return nil, err
	}
	drivers := make(map[string]spi.RuntimeDriver)
	for _, m := range manifests {
		if m.Spec.ProtocolFamily != "acp" {
			continue
		}
		driver := acp.New(acp.SpecFromManifest(m))
		if drivers[driver.ID()] != nil {
			return nil, fmt.Errorf("duplicate runtime driver ID %q", driver.ID())
		}
		drivers[driver.ID()] = driver
	}
	return drivers, nil
}

func declarativeHooks(cfg config.Config) ([]spi.LifecycleHook, error) {
	manifests, err := config.LoadHookManifests(cfg.HooksDir)
	if err != nil {
		return nil, err
	}
	return hooks.LoadFromManifests(manifests)
}

type pluginDeclarations struct {
	drivers map[string]spi.RuntimeDriver
	hooks   map[string]spi.LifecycleHook
}

func (s *PluginSupervisor) reloadDeclarations() error {
	drivers, err := declarativeDrivers(s.cfg)
	if err != nil {
		return err
	}
	hooks, err := declarativeHooks(s.cfg)
	if err != nil {
		return err
	}
	for id := range drivers {
		if _, exists := s.runtimes.Get(id); exists && s.declarations.drivers[id] == nil {
			return fmt.Errorf("duplicate runtime driver ID %q", id)
		}
	}

	byName := make(map[string]spi.LifecycleHook, len(hooks))
	for _, hook := range hooks {
		if byName[hook.Name()] != nil {
			return fmt.Errorf("duplicate lifecycle hook %q", hook.Name())
		}
		byName[hook.Name()] = hook
	}
	for _, g := range s.live {
		if g.hook != nil && byName[g.hook.Name()] != nil {
			return fmt.Errorf("duplicate lifecycle hook %q", g.hook.Name())
		}
	}
	for _, driver := range drivers {
		_ = s.runtimes.Upsert(driver)
	}
	for id := range s.declarations.drivers {
		if drivers[id] == nil {
			s.runtimes.Unregister(id)
		}
	}
	s.declarations = pluginDeclarations{drivers, byName}
	s.replaceHooks()
	return nil
}

func (s *PluginSupervisor) replaceHooks() {
	all := make([]spi.LifecycleHook, 0, len(s.declarations.hooks))
	for _, hook := range s.declarations.hooks {
		all = append(all, hook)
	}
	for _, g := range s.live {
		if g.hook != nil {
			all = append(all, g.hook)
		}
	}
	s.kernel.ReplaceLifecycleHooks(all)
}
