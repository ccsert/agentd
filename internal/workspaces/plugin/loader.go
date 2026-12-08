package plugin

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"agentd.dev/agentd/internal/procgroup"
	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	goplugin "github.com/hashicorp/go-plugin"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const PluginKey = "agentd_workspace"

// HandshakeConfig defines the magic cookie shared between agentd and polyglot
// gRPC workspace plugins (Go, TypeScript/Node, Python, Rust).
var HandshakeConfig = goplugin.HandshakeConfig{
	ProtocolVersion:  1,
	MagicCookieKey:   "AGENTD_WORKSPACE_PLUGIN",
	MagicCookieValue: "agentd-v1-workspace-spi",
}

// GRPCPlugin adapts agentd.v1.WorkspacePluginService onto hashicorp/go-plugin.
type GRPCPlugin struct {
	goplugin.NetRPCUnsupportedPlugin
	Impl agentdv1.WorkspacePluginServiceServer
}

func (p *GRPCPlugin) GRPCServer(_ *goplugin.GRPCBroker, s *grpc.Server) error {
	agentdv1.RegisterWorkspacePluginServiceServer(s, p.Impl)
	return nil
}

func (p *GRPCPlugin) GRPCClient(_ context.Context, _ *goplugin.GRPCBroker, c *grpc.ClientConn) (any, error) {
	return agentdv1.NewWorkspacePluginServiceClient(c), nil
}

// LoadedPlugin holds a running out-of-process gRPC plugin client and its providers.
type LoadedPlugin struct {
	Path      string
	Client    *goplugin.Client
	RPC       agentdv1.WorkspacePluginServiceClient
	Providers []spi.WorkspaceProvider
}

func (l *LoadedPlugin) Close() {
	if l.Client != nil {
		l.Client.Kill()
	}
}

func LoadFromBinary(ctx context.Context, binPath, expectedSHA256 string) (*LoadedPlugin, error) {
	cmd := exec.Command(binPath)
	if cmd.Err != nil {
		return nil, cmd.Err
	}
	if expectedSHA256 != "" {
		actual, err := fileSHA256(cmd.Path)
		if err != nil {
			return nil, fmt.Errorf("hash plugin %s: %w", binPath, err)
		}
		if !strings.EqualFold(actual, expectedSHA256) {
			return nil, fmt.Errorf("plugin %s sha256 mismatch: got %s want %s", binPath, actual, expectedSHA256)
		}
	}

	client := goplugin.NewClient(&goplugin.ClientConfig{
		HandshakeConfig:  HandshakeConfig,
		Plugins:          map[string]goplugin.Plugin{PluginKey: &GRPCPlugin{}},
		Cmd:              cmd,
		AllowedProtocols: []goplugin.Protocol{goplugin.ProtocolGRPC},
	})

	rpcClient, err := client.Client()
	if err != nil {
		client.Kill()
		return nil, fmt.Errorf("connect plugin %s: %w", binPath, err)
	}
	raw, err := rpcClient.Dispense(PluginKey)
	if err != nil {
		client.Kill()
		return nil, fmt.Errorf("dispense plugin %s: %w", binPath, err)
	}
	svc, ok := raw.(agentdv1.WorkspacePluginServiceClient)
	if !ok {
		client.Kill()
		return nil, fmt.Errorf("unexpected plugin client type from %s", binPath)
	}

	manifest, err := svc.GetWorkspacePluginManifest(ctx, &agentdv1.GetWorkspacePluginManifestRequest{})
	if err != nil {
		client.Kill()
		return nil, fmt.Errorf("query plugin manifest %s: %w", binPath, err)
	}
	if version := strings.TrimSpace(manifest.GetApiVersion()); version != "1" {
		client.Kill()
		return nil, fmt.Errorf("plugin %s api_version mismatch: got %q, want %q", binPath, version, "1")
	}

	loaded := &LoadedPlugin{Path: binPath, Client: client, RPC: svc}
	names := manifest.GetDriverNames()
	if len(names) == 0 {
		loaded.Close()
		return nil, fmt.Errorf("workspace plugin %s declares no driver names", binPath)
	}
	for _, name := range names {
		if strings.TrimSpace(name) == "" {
			loaded.Close()
			return nil, fmt.Errorf("workspace plugin %s declares a blank driver name", binPath)
		}
		provider := &remoteProvider{name: name, rpc: svc}
		loaded.Providers = append(loaded.Providers, provider.withCapabilities(manifest))
	}
	return loaded, nil
}

func DiscoverAndLoad(ctx context.Context, pluginsDir string, allowlist map[string]string) ([]*LoadedPlugin, error) {
	entries, err := os.ReadDir(pluginsDir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read plugins dir %s: %w", pluginsDir, err)
	}
	var loaded []*LoadedPlugin
	for _, e := range entries {
		if e.IsDir() || !strings.HasPrefix(e.Name(), "agentd-workspace-") {
			continue
		}
		binPath := filepath.Join(pluginsDir, e.Name())
		expectedHash := ""
		if len(allowlist) > 0 {
			h, ok := allowlist[e.Name()]
			if !ok {
				continue
			}
			if h == "" {
				for _, p := range loaded {
					p.Close()
				}
				return nil, fmt.Errorf("plugin %s has an empty sha256 allowlist entry", binPath)
			}
			expectedHash = h
		}
		p, err := LoadFromBinary(ctx, binPath, expectedHash)
		if err != nil {
			for _, p := range loaded {
				p.Close()
			}
			return nil, err
		}
		loaded = append(loaded, p)
	}
	return loaded, nil
}

func fileSHA256(path string) (string, error) {
	return procgroup.ExecutableSHA256(path)
}

type remoteProvider struct {
	name string
	rpc  agentdv1.WorkspacePluginServiceClient
}

func (p *remoteProvider) Name() string { return p.name }
func (p *remoteProvider) Mode() agentdv1.WorkspaceMode {
	return agentdv1.WorkspaceMode_WORKSPACE_MODE_PLUGIN
}

func (p *remoteProvider) Prepare(ctx context.Context, sessionID string, spec *agentdv1.WorkspaceSpec) (spi.PreparedWorkspace, error) {
	resp, err := p.rpc.PreparePluginWorkspace(ctx, &agentdv1.PreparePluginWorkspaceRequest{
		DriverName: p.name, SessionId: sessionID, Spec: spec,
	})
	if err != nil {
		return spi.PreparedWorkspace{}, err
	}
	return spi.PreparedWorkspace{
		Driver: p.name, Path: resp.GetPath(), Branch: resp.GetBranch(),
		HeadSHA: resp.GetHeadSha(), ManagedWT: resp.GetManagedWorktree(),
		ContainerID: resp.GetContainerId(), ContainerWorkdir: resp.GetContainerWorkdir(),
	}, nil
}

type inspectingProvider struct{ *remoteProvider }
type cleaningProvider struct{ *remoteProvider }

func (p *remoteProvider) withCapabilities(manifest *agentdv1.GetWorkspacePluginManifestResponse) spi.WorkspaceProvider {
	inspector := inspectingProvider{p}
	cleaner := cleaningProvider{p}
	switch {
	case manifest.GetSupportsInspect() && manifest.GetSupportsCleanup():
		return struct {
			spi.WorkspaceProvider
			spi.WorkspaceInspector
			spi.WorkspaceCleaner
		}{p, inspector, cleaner}
	case manifest.GetSupportsInspect():
		return inspector
	case manifest.GetSupportsCleanup():
		return cleaner
	default:
		return p
	}
}

func (p inspectingProvider) Inspect(ctx context.Context, path string) (*agentdv1.WorkspaceSummary, error) {
	resp, err := p.rpc.InspectPluginWorkspace(ctx, &agentdv1.InspectPluginWorkspaceRequest{DriverName: p.name, Path: path})
	if status.Code(err) == codes.Unimplemented {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	summary := resp.GetSummary()
	if summary != nil {
		if summary.GetDriver() == "" {
			summary.Driver = p.name
		}
		if summary.GetMode() == agentdv1.WorkspaceMode_WORKSPACE_MODE_UNSPECIFIED {
			summary.Mode = p.Mode()
		}
	}
	return summary, nil
}

func (p cleaningProvider) Cleanup(ctx context.Context, sessionID string, prepared spi.PreparedWorkspace) error {
	resp, err := p.rpc.CleanupPluginWorkspace(ctx, &agentdv1.CleanupPluginWorkspaceRequest{
		DriverName: p.name, SessionId: sessionID, Path: prepared.Path, ContainerId: prepared.ContainerID,
	})
	if status.Code(err) == codes.Unimplemented {
		return fmt.Errorf("workspace plugin %q declared cleanup support but CleanupPluginWorkspace is unimplemented: %w", p.name, err)
	}
	if err != nil {
		return err
	}
	if !resp.GetCleaned() {
		message := resp.GetMessage()
		if message == "" {
			message = "plugin did not confirm cleanup"
		}
		return fmt.Errorf("workspace driver %q cleanup failed: %s", p.name, message)
	}
	return nil
}
