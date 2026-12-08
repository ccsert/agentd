package app

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"agentd.dev/agentd/internal/hooks"
	"agentd.dev/agentd/internal/pluginmgr"
	driverplugin "agentd.dev/agentd/internal/runtimes/plugin"
	"agentd.dev/agentd/internal/spi"
	workspaceplugin "agentd.dev/agentd/internal/workspaces/plugin"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
)

type pluginManifest interface {
	proto.Message
	GetApiVersion() string
	GetPluginVersion() string
	GetOptionSchemas() []*pb.PluginOptionSchema
}

type pluginClient interface{ Close() }

func (s *PluginSupervisor) stage(ctx context.Context, name, path, expected string) (*pluginGeneration, []*pb.PluginOptionSchema, error) {
	schemas, err := pluginmgr.LoadOptionSchemas(s.cfg, name)
	if err != nil {
		return nil, nil, err
	}
	env, secrets, err := pluginmgr.ResolveSubprocessEnv(s.cfg, name, schemas)
	if err != nil {
		return nil, nil, err
	}
	s.registerSecrets(secrets...)

	// A manifest can add a default or introduce a secret known to the profile.
	// Restart once with the validated environment before publishing any routes.
	for attempt := 0; attempt < 2; attempt++ {
		g, err := loadPluginGeneration(ctx, name, path, expected, env)
		if err != nil {
			return nil, nil, err
		}
		liveSchemas := g.manifest.GetOptionSchemas()
		if err := validateLiveSchemaKeys(liveSchemas); err != nil {
			g.Close()
			return nil, nil, err
		}
		s.registerSecrets(reclassifiedSecrets(liveSchemas, env)...)
		merged := pluginmgr.MergeSchemas(schemas, liveSchemas)
		validated, secrets, err := pluginmgr.ResolveSubprocessEnv(s.cfg, name, merged)
		for _, schema := range merged {
			schema.Description = s.scrub(schema.Description)
		}
		if err != nil {
			g.Close()
			return nil, merged, err
		}
		s.registerSecrets(secrets...)
		if !slices.Equal(env, validated) {
			g.Close()
			// Pin the restart to the same binary even without an allowlist.
			expected, env = g.record.SHA256, validated
			continue
		}
		options, errs := pluginmgr.ResolveOptionStates(s.cfg, name, merged)
		if err := errors.Join(errs...); err != nil {
			g.Close()
			return nil, merged, err
		}
		g.options = options
		g.record.OptionSchemas = merged
		g.record.PluginVersion = s.scrub(g.record.PluginVersion)
		return g, nil, nil
	}
	return nil, nil, errors.New("plugin option environment changed during startup")
}

func validateLiveSchemaKeys(schemas []*pb.PluginOptionSchema) error {
	keys := make(map[string]bool)
	for _, schema := range schemas {
		key := schema.GetKey()
		if err := pluginmgr.ValidateOptionKey(key); err != nil {
			return err
		}
		if keys[key] {
			return fmt.Errorf("duplicate live option schema for %q", key)
		}
		keys[key] = true
		if schema.GetSecret() && schema.GetDefaultValue() != "" {
			return fmt.Errorf("secret option %q cannot declare a default", key)
		}
	}
	return nil
}

func reclassifiedSecrets(schemas []*pb.PluginOptionSchema, env []string) []string {
	var secrets []string
	for _, schema := range schemas {
		if !schema.GetSecret() {
			continue
		}
		prefix := "AGENTD_PLUGIN_OPT_" + strings.ToUpper(schema.GetKey()) + "="
		for _, item := range env {
			if value, ok := strings.CutPrefix(item, prefix); ok {
				secrets = append(secrets, value)
			}
		}
	}
	return secrets
}

func loadPluginGeneration(ctx context.Context, name, path, expected string, env []string) (*pluginGeneration, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	g := &pluginGeneration{name: name, kind: pluginmgr.PluginKindFromName(name), zeroCh: make(chan struct{})}
	// Even without configured options, suppress inherited AGENTD_PLUGIN_OPT_*.
	env = append([]string{}, env...)
	switch g.kind {
	case pb.PluginKind_PLUGIN_KIND_DRIVER:
		p, err := driverplugin.LoadFromBinaryWithEnv(ctx, path, expected, env)
		if err != nil {
			return nil, err
		}
		g.attach(p, p.Manifest, p.SHA256)
		if err := g.attachDrivers(p.Drivers); err != nil {
			g.Close()
			return nil, err
		}
		if p.Manifest.GetSupportsSessionList() {
			g.record.Capabilities = append(g.record.Capabilities, "list_sessions")
		}
		if p.Manifest.GetSupportsCompact() {
			g.record.Capabilities = append(g.record.Capabilities, "compact")
		}
	case pb.PluginKind_PLUGIN_KIND_WORKSPACE:
		p, err := workspaceplugin.LoadFromBinaryWithEnv(ctx, path, expected, env)
		if err != nil {
			return nil, err
		}
		g.attach(p, p.Manifest, p.SHA256)
		g.providers = make(map[string]spi.WorkspaceProvider, len(p.Providers))
		for _, provider := range p.Providers {
			name := provider.Name()
			if g.providers[name] != nil {
				g.Close()
				return nil, fmt.Errorf("duplicate workspace provider %q", name)
			}
			g.providers[name] = wrapWorkspace(g, provider)
		}
		if p.Manifest.GetSupportsInspect() {
			g.record.Capabilities = append(g.record.Capabilities, "inspect")
		}
		if p.Manifest.GetSupportsCleanup() {
			g.record.Capabilities = append(g.record.Capabilities, "cleanup")
		}
	case pb.PluginKind_PLUGIN_KIND_HOOK:
		p, err := hooks.LoadFromBinaryWithEnv(ctx, path, expected, env)
		if err != nil {
			return nil, err
		}
		g.attach(p, p.Manifest, p.SHA256)
		g.hook = pluginHook{p.Hook, g}
		for _, point := range p.Manifest.GetHookPoints() {
			g.record.Capabilities = append(g.record.Capabilities, point.String())
		}
	default:
		return nil, errors.New("invalid external plugin name")
	}
	return g, nil
}

func (g *pluginGeneration) attach(client pluginClient, manifest pluginManifest, digest string) {
	g.client, g.closeFn, g.manifest = client, client.Close, manifest
	g.record = pluginmgr.CachedLoadRecord{
		APIVersion: strings.TrimSpace(manifest.GetApiVersion()), PluginVersion: manifest.GetPluginVersion(),
		SHA256: digest, LoadedAt: time.Now().UTC(),
	}
}

func (g *pluginGeneration) attachDrivers(drivers []spi.RuntimeDriver) error {
	if len(drivers) == 0 {
		return errors.New("manifest declares no runtime IDs")
	}
	g.drivers = make(map[string]spi.RuntimeDriver, len(drivers))
	for _, driver := range drivers {
		id := driver.ID()
		if strings.TrimSpace(id) == "" {
			return errors.New("manifest declares a blank runtime ID")
		}
		if g.drivers[id] != nil {
			return fmt.Errorf("duplicate runtime driver ID %q", id)
		}
		g.drivers[id] = wrapDriver(g, driver)
	}
	return nil
}
