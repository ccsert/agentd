package app

import (
	"context"
	"fmt"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/hooks"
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
	manifests, err := config.LoadHookManifests(cfg.HooksDir)
	if err != nil {
		return nil, nil, err
	}
	all, err := hooks.LoadFromManifests(manifests)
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
