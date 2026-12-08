package plugin

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"agentd.dev/agentd/internal/procgroup"
	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/hashicorp/go-hclog"
	goplugin "github.com/hashicorp/go-plugin"
	"github.com/hashicorp/go-plugin/runner"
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
	SHA256    string
	Manifest  *agentdv1.GetWorkspacePluginManifestResponse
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
	return LoadFromBinaryWithEnv(ctx, binPath, expectedSHA256, nil)
}

// LoadFromBinaryWithEnv sets options on the child process only. A non-nil
// environment slice opts into isolation from inherited plugin options.
func LoadFromBinaryWithEnv(ctx context.Context, binPath, expectedSHA256 string, extraEnv []string) (*LoadedPlugin, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	cmd := exec.Command(binPath)
	if cmd.Err != nil {
		return nil, cmd.Err
	}
	actual, err := fileSHA256(cmd.Path)
	if err != nil {
		return nil, fmt.Errorf("hash plugin %s: %w", binPath, err)
	}
	if expectedSHA256 != "" && !strings.EqualFold(actual, expectedSHA256) {
		return nil, fmt.Errorf("plugin %s sha256 mismatch: got %s want %s", binPath, actual, expectedSHA256)
	}
	cmd.Env = os.Environ()
	if extraEnv != nil {
		cmd.Env = slices.DeleteFunc(cmd.Env, func(entry string) bool {
			return strings.HasPrefix(strings.ToUpper(entry), "AGENTD_PLUGIN_OPT_")
		})
		cmd.Env = append(cmd.Env, extraEnv...)
	}

	startupTimeout := time.Minute
	if deadline, ok := ctx.Deadline(); ok {
		startupTimeout = min(startupTimeout, time.Until(deadline))
		if startupTimeout <= 0 {
			return nil, context.DeadlineExceeded
		}
	}
	var stopStartup func() bool
	defer func() {
		if stopStartup != nil {
			stopStartup()
		}
	}()
	clientConfig := &goplugin.ClientConfig{
		HandshakeConfig:  HandshakeConfig,
		Plugins:          map[string]goplugin.Plugin{PluginKey: &GRPCPlugin{}},
		AllowedProtocols: []goplugin.Protocol{goplugin.ProtocolGRPC},
		SkipHostEnv:      true,
		StartTimeout:     startupTimeout,
		Logger:           hclog.NewNullLogger(),
		// Bound graceful shutdown so a hung peer cannot block Kill.
		GRPCDialOptions: []grpc.DialOption{grpc.WithDefaultServiceConfig(`{"methodConfig":[{"name":[{"service":"plugin.GRPCController","method":"Shutdown"}],"timeout":"1s"}]}`)},
	}
	if socketTmp := procgroup.PluginSocketTempDir(); socketTmp != "" {
		clientConfig.UnixSocketConfig = &goplugin.UnixSocketConfig{TempDir: socketTmp}
	}
	if extraEnv == nil {
		// Keep the legacy client's process and reattach information available.
		checksum, err := hex.DecodeString(actual)
		if err != nil {
			return nil, fmt.Errorf("decode plugin sha256: %w", err)
		}
		clientConfig.Cmd = cmd
		clientConfig.SecureConfig = &goplugin.SecureConfig{Checksum: checksum, Hash: sha256.New()}
	} else {
		clientConfig.RunnerFunc = func(_ hclog.Logger, protocol *exec.Cmd, socketDir string) (runner.Runner, error) {
			cmd.Env = append(cmd.Env, protocol.Env...)
			cmd.Stdin = protocol.Stdin
			proc := &pluginProcess{cmd: cmd, socketDir: socketDir, digest: actual}
			stopStartup = context.AfterFunc(ctx, func() { _ = proc.Kill(ctx) })
			return proc, nil
		}
	}
	client := goplugin.NewClient(clientConfig)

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

	loaded := &LoadedPlugin{Path: binPath, SHA256: actual, Manifest: manifest, Client: client, RPC: svc}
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
