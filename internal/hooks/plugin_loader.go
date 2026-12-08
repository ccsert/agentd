package hooks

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
	"sync"
	"time"

	"agentd.dev/agentd/internal/procgroup"
	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/hashicorp/go-hclog"
	goplugin "github.com/hashicorp/go-plugin"
	"github.com/hashicorp/go-plugin/runner"
	"google.golang.org/grpc"
)

const PluginKey = "agentd_hook"

// HandshakeConfig defines the magic cookie shared between agentd and polyglot
// gRPC lifecycle hook plugins (Go, TypeScript/Node, Python, Rust).
var HandshakeConfig = goplugin.HandshakeConfig{
	ProtocolVersion:  1,
	MagicCookieKey:   "AGENTD_HOOK_PLUGIN",
	MagicCookieValue: "agentd-v1-hook-spi",
}

// GRPCPlugin adapts agentd.v1.HookPluginService onto hashicorp/go-plugin.
type GRPCPlugin struct {
	goplugin.NetRPCUnsupportedPlugin
	Impl agentdv1.HookPluginServiceServer
}

func (p *GRPCPlugin) GRPCServer(_ *goplugin.GRPCBroker, s *grpc.Server) error {
	agentdv1.RegisterHookPluginServiceServer(s, p.Impl)
	return nil
}

func (p *GRPCPlugin) GRPCClient(_ context.Context, _ *goplugin.GRPCBroker, c *grpc.ClientConn) (any, error) {
	return agentdv1.NewHookPluginServiceClient(c), nil
}

// LoadedPlugin holds a running out-of-process gRPC plugin client and its lifecycle hook.
type LoadedPlugin struct {
	SHA256    string
	Manifest  *agentdv1.GetHookPluginManifestResponse
	Path      string
	Client    *goplugin.Client
	RPC       agentdv1.HookPluginServiceClient
	Hook      spi.LifecycleHook
	closeOnce sync.Once
}

func (l *LoadedPlugin) Close() {
	if l.Client != nil {
		l.closeOnce.Do(l.Client.Kill)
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
	absolutePath, err := filepath.Abs(binPath)
	if err != nil {
		return nil, err
	}
	cmd := exec.Command(absolutePath)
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
	svc, ok := raw.(agentdv1.HookPluginServiceClient)
	if !ok {
		client.Kill()
		return nil, fmt.Errorf("unexpected plugin client type from %s", binPath)
	}

	manifest, err := svc.GetHookPluginManifest(ctx, &agentdv1.GetHookPluginManifestRequest{})
	if err != nil {
		client.Kill()
		return nil, fmt.Errorf("query plugin manifest %s: %w", binPath, err)
	}
	if version := strings.TrimSpace(manifest.GetApiVersion()); version != "1" {
		client.Kill()
		return nil, fmt.Errorf("plugin %s api_version mismatch: got %q, want %q", binPath, version, "1")
	}

	name := manifest.GetPluginName()
	if name == "" {
		name = filepath.Base(binPath)
	}
	hook := &remoteHook{
		hookInfo: hookInfo{
			name: name, priority: int(manifest.GetPriority()),
			points: manifest.GetHookPoints(), policy: manifest.GetDefaultFailurePolicy(),
			timeout: time.Duration(manifest.GetDefaultTimeoutMs()) * time.Millisecond,
		},
		rpc: svc,
	}
	return &LoadedPlugin{Path: binPath, SHA256: actual, Manifest: manifest, Client: client, RPC: svc, Hook: hook}, nil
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
		if e.IsDir() || !strings.HasPrefix(e.Name(), "agentd-hook-") {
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

type hookInfo struct {
	name     string
	priority int
	points   []agentdv1.HookPoint
	policy   agentdv1.HookFailurePolicy
	timeout  time.Duration
}

func (h hookInfo) Name() string                              { return h.name }
func (h hookInfo) Priority() int                             { return h.priority }
func (h hookInfo) Points() []agentdv1.HookPoint              { return slices.Clone(h.points) }
func (h hookInfo) FailurePolicy() agentdv1.HookFailurePolicy { return h.policy }
func (h hookInfo) Timeout() time.Duration                    { return h.timeout }

type remoteHook struct {
	hookInfo
	rpc agentdv1.HookPluginServiceClient
}

func verifySHA256(path, expected string) error {
	actual, err := fileSHA256(path)
	if err != nil {
		return fmt.Errorf("hash %s: %w", path, err)
	}
	if !strings.EqualFold(actual, expected) {
		return fmt.Errorf("%s sha256 mismatch: got %s want %s", path, actual, expected)
	}
	return nil
}
func fileSHA256(path string) (string, error) {
	return procgroup.ExecutableSHA256(path)
}

func (h *remoteHook) BeforeStartRun(ctx context.Context, req *agentdv1.BeforeStartRunRequest) (*agentdv1.BeforeStartRunResponse, error) {
	return h.rpc.BeforeStartRun(ctx, req)
}

func (h *remoteHook) AfterWorkspacePrepare(ctx context.Context, req *agentdv1.AfterWorkspacePrepareRequest) (*agentdv1.AfterWorkspacePrepareResponse, error) {
	return h.rpc.AfterWorkspacePrepare(ctx, req)
}

func (h *remoteHook) BeforeDeliverInput(ctx context.Context, req *agentdv1.BeforeDeliverInputRequest) (*agentdv1.BeforeDeliverInputResponse, error) {
	return h.rpc.BeforeDeliverInput(ctx, req)
}

func (h *remoteHook) EvaluateInteraction(ctx context.Context, req *agentdv1.EvaluateInteractionRequest) (*agentdv1.EvaluateInteractionResponse, error) {
	return h.rpc.EvaluateInteraction(ctx, req)
}

func (h *remoteHook) AfterRunCompleted(ctx context.Context, req *agentdv1.AfterRunCompletedRequest) (*agentdv1.AfterRunCompletedResponse, error) {
	return h.rpc.AfterRunCompleted(ctx, req)
}
