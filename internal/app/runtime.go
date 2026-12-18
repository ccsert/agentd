package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"time"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/credentials"
	"agentd.dev/agentd/internal/events"
	"agentd.dev/agentd/internal/hooks"
	"agentd.dev/agentd/internal/localnet"
	"agentd.dev/agentd/internal/mcpbroker"
	"agentd.dev/agentd/internal/runtimes/acp"
	"agentd.dev/agentd/internal/runtimes/bottega"
	"agentd.dev/agentd/internal/runtimes/claude"
	"agentd.dev/agentd/internal/runtimes/codex"
	"agentd.dev/agentd/internal/runtimes/cursor"
	"agentd.dev/agentd/internal/runtimes/droid"
	"agentd.dev/agentd/internal/runtimes/dsh"
	"agentd.dev/agentd/internal/runtimes/kimi"
	"agentd.dev/agentd/internal/runtimes/muse"
	"agentd.dev/agentd/internal/runtimes/pi"
	"agentd.dev/agentd/internal/runtimes/plugin"
	"agentd.dev/agentd/internal/runtimes/qoder"
	"agentd.dev/agentd/internal/runtimes/qwen"
	"agentd.dev/agentd/internal/spi"
	"agentd.dev/agentd/internal/storage/localfs"
	"agentd.dev/agentd/internal/store/sqlite"
	"agentd.dev/agentd/internal/telemetry"
	"agentd.dev/agentd/internal/transport"
	"agentd.dev/agentd/internal/version"
	"agentd.dev/agentd/internal/workspaces/docker"
	"agentd.dev/agentd/internal/workspaces/ephemeral"
	"agentd.dev/agentd/internal/workspaces/gitworktree"
	"agentd.dev/agentd/internal/workspaces/localdir"
	wsplugin "agentd.dev/agentd/internal/workspaces/plugin"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/google/uuid"
	"golang.org/x/sync/errgroup"
)

// Application is the single composition root wiring registries, built-in and
// external plugins, micro-kernel, store, and phased graceful drain on SIGTERM.
type Application struct {
	WorkspaceGrantsEnabled bool
	profileLock            *os.File
	Config                 config.Config
	MachineID              string
	Store                  spi.Store
	Bus                    *events.Bus
	Telemetry              *telemetry.Provider
	Runtimes               *spi.RuntimeRegistry
	Workspace              *spi.WorkspaceRegistry
	Kernel                 *core.Kernel
	Plugins                []*plugin.LoadedPlugin
	Logger                 *slog.Logger
	PluginSupervisor       *PluginSupervisor
	WorkspacePlugins       []*wsplugin.LoadedPlugin
	HookPlugins            []*hooks.LoadedPlugin
	Hooks                  []spi.LifecycleHook
}

// BuildRuntimes composes the runtime registry (built-in protocol families +
// zero-code YAML ACP manifests + verified hashicorp/go-plugin external drivers).
func BuildRuntimes(ctx context.Context, cfg config.Config) (*spi.RuntimeRegistry, []*plugin.LoadedPlugin, error) {
	reg := buildBuiltinRuntimes(cfg)
	drivers, err := declarativeDrivers(cfg)
	if err != nil {
		return nil, nil, err
	}
	for _, driver := range drivers {
		if err := reg.Register(driver); err != nil {
			return nil, nil, err
		}
	}

	// Polyglot out-of-process plugins via hashicorp/go-plugin (gRPC).
	plugins, err := plugin.DiscoverAndLoad(ctx, cfg.PluginsDir, cfg.PluginAllowlist)
	if err != nil {
		return nil, plugins, err
	}
	for _, p := range plugins {
		for _, d := range p.Drivers {
			if err := reg.Register(d); err != nil {
				closePlugins(plugins)
				return nil, nil, err
			}
		}
	}
	return reg, plugins, nil
}

// ProbeBuiltinRuntimes reports local built-ins without loading extensions.
func ProbeBuiltinRuntimes(ctx context.Context, cfg config.Config, ids []string) ([]*agentdv1.RuntimeDescriptor, error) {
	return buildBuiltinRuntimes(cfg).ProbeAll(ctx, agentdv1.ProbeLevel_PROBE_LEVEL_LOCAL, ids)
}

func buildBuiltinRuntimes(cfg config.Config) *spi.RuntimeRegistry {
	reg := spi.NewRuntimeRegistry()

	// Built-in protocol families (1 line each; zero kernel changes needed to extend).
	reg.MustRegister(codex.NewWithSessionStore("codex", cfg.RuntimeSessionsDir()))
	reg.MustRegister(claude.New("claude"))
	reg.MustRegister(pi.NewWithSessionStore("pi", cfg.RuntimeSessionsDir()))
	reg.MustRegister(cursor.New("cursor"))
	reg.MustRegister(dsh.New("dsh"))
	reg.MustRegister(kimi.New("kimi"))
	reg.MustRegister(qwen.New("qwen"))
	reg.MustRegister(bottega.New("bottega"))
	reg.MustRegister(muse.New("muse"))
	reg.MustRegister(droid.New("droid"))
	reg.MustRegister(qoder.New("qodercli"))
	for _, preset := range acp.BuiltinPresets() {
		reg.MustRegister(acp.New(preset))
	}

	return reg
}

// BuildWorkspaces composes the workspace/sandbox provider registry.
func BuildWorkspaces(cfg config.Config) *spi.WorkspaceRegistry {
	mode := agentdv1.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE
	if cfg.EffectiveDefaultWorkspaceMode() == config.DefaultWorkspaceLocalDir {
		mode = agentdv1.WorkspaceMode_WORKSPACE_MODE_LOCAL_DIR
	}
	reg := spi.NewWorkspaceRegistry(mode)
	reg.MustRegister(localdir.New(cfg.AllowedWorkspaceRoot))
	reg.MustRegister(ephemeral.New(cfg.EffectiveScratchDir()))
	gitRoots := cfg.AllowedWorkspaceRoot
	if len(gitRoots) > 0 {
		gitRoots = append(append([]string(nil), gitRoots...), cfg.WorktreesDir())
	}
	gitProvider := gitworktree.New(cfg.RepoCacheDir(), cfg.WorktreesDir()).
		WithAllowedRoots(gitRoots).
		WithScratchDir(cfg.EffectiveScratchDir()).
		WithRepoCredentialResolver(storeRepoCredentialResolver{store: credentials.NewStore(cfg.Profile, cfg.DataDir)}).
		WithCABundlePath(cfg.RepoCABundlePath)
	reg.MustRegister(gitProvider)
	reg.MustRegister(docker.New(cfg.WorktreesDir(), cfg.AllowedWorkspaceRoot))
	return reg
}

// Compose initializes the complete agentd micro-kernel application for a profile.
func Compose(ctx context.Context, cfg config.Config, logger *slog.Logger) (*Application, error) {
	return ComposeWithLockWait(ctx, cfg, logger, 0)
}

// ComposeWithLockWait waits only on contention, never on invalid configuration.
func ComposeWithLockWait(ctx context.Context, cfg config.Config, logger *slog.Logger, wait time.Duration) (*Application, error) {
	lock, err := waitProfileLock(ctx, cfg, wait)
	if err != nil {
		return nil, err
	}
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	}
	application := &Application{Config: cfg, Logger: logger, profileLock: lock}
	ready := false
	defer func() {
		if !ready {
			application.Close()
		}
	}()

	st, err := sqlite.Open(ctx, cfg.StateDBPath())
	if err != nil {
		return nil, err
	}
	application.Store = st

	machineID, ok, err := st.GetMachineID(ctx, cfg.Profile)
	if err != nil {
		return nil, err
	}
	if !ok {
		if id, err := uuid.NewV7(); err == nil {
			machineID = id.String()
		} else {
			machineID = uuid.NewString()
		}
		if err := st.UpsertMachineState(ctx, cfg.Profile, machineID, cfg.ControlPlaneEndpoint); err != nil {
			return nil, err
		}
	}
	application.MachineID = machineID
	application.Runtimes = buildBuiltinRuntimes(cfg)
	application.Workspace = BuildWorkspaces(cfg)
	bus := events.NewBus()
	tel, err := telemetry.Setup(ctx, cfg.Telemetry, cfg.Profile, machineID, version.Version)
	if err != nil {
		return nil, fmt.Errorf("setup telemetry: %w", err)
	}
	application.Bus, application.Telemetry = bus, tel

	tel.Attach(bus)
	stores := spi.NewArtifactStoreRegistry(cfg.EffectiveDefaultStorageDriver())
	stores.MustRegister(localfs.New(cfg.EffectiveArtifactsDir()))
	kernel := core.NewKernel(application.Runtimes, application.Workspace, st, bus, tel.RecordHook()).
		WithMaxRecordPayloadBytes(cfg.EffectiveMaxRecordPayloadBytes()).
		WithAgentBroker(mcpbroker.NewAgentBrokerFactory()).WithWarmMCPBridge(mcpbroker.OpenWarmMCPBridge).WithStorage(core.StorageConfig{
		Stores: stores, ScratchDir: cfg.EffectiveScratchDir(), ArtifactsDir: cfg.EffectiveArtifactsDir(),
		SessionStoreDir: cfg.RuntimeSessionsDir(),
		WorktreesDir:    cfg.WorktreesDir(), MaxSnapshotBytes: cfg.EffectiveMaxSnapshotBytes(),
		AllowedArtifactHosts: cfg.AllowedArtifactHosts, AllowedWorkspaceRoots: cfg.AllowedWorkspaceRoot,
	})
	if len(cfg.AllowedWorkspaceRoot) > 0 {
		skillRoots := append([]string(nil), cfg.AllowedWorkspaceRoot...)
		if cfg.SkillsDir != "" {
			skillRoots = append(skillRoots, cfg.SkillsDir)
		}
		kernel.WithAllowedSkillRoots(skillRoots...)
	}
	application.Kernel = kernel
	supervisor := newPluginSupervisor(application)
	application.PluginSupervisor = supervisor
	if _, err := supervisor.reload(ctx, nil, true); err != nil {
		return nil, supervisor.sanitizedError(err)
	}
	for _, generation := range supervisor.live {
		switch client := generation.client.(type) {
		case *plugin.LoadedPlugin:
			application.Plugins = append(application.Plugins, client)
		case *wsplugin.LoadedPlugin:
			application.WorkspacePlugins = append(application.WorkspacePlugins, client)
		case *hooks.LoadedPlugin:
			application.HookPlugins = append(application.HookPlugins, client)
		}
	}
	application.Hooks = kernel.LifecycleHooks()
	kernel.SetHybridPolicy(core.HybridPolicy{
		Profile: cfg.Profile, LocalSyncMode: localSyncMode(cfg),
		RemoteDispatchMode: cfg.EffectiveRemoteDispatchMode(), MaxConcurrentRuns: cfg.MaxConcurrentRuns,
		MaxRemoteConcurrentRuns: cfg.EffectiveMaxRemoteConcurrentRuns(),
	})
	if err := kernel.LoadCachedCapabilityBundle(ctx); err != nil {
		return nil, fmt.Errorf("load cached capability bundle: %w", err)
	}
	reconciled, err := kernel.ReconcileInterruptedRuns(ctx)
	if err != nil {
		return nil, fmt.Errorf("reconcile interrupted runs: %w", err)
	}
	if reconciled > 0 {
		logger.Warn("reconciled interrupted runs after unclean shutdown",
			"profile", cfg.Profile,
			"count", reconciled,
		)
	}

	swept, sweepErr := kernel.ReconcileScratch(ctx)
	if sweepErr != nil {
		logger.Warn("scratch reconciliation incomplete", "count", swept, "error", sweepErr)
	} else if swept > 0 {
		logger.Info("removed stale scratch entries", "count", swept)
	}

	ready = true
	return application, nil
}

func localSyncMode(cfg config.Config) agentdv1.LocalSyncMode {
	switch cfg.EffectiveLocalSyncMode() {
	case config.LocalSyncModeFullRedacted:
		return agentdv1.LocalSyncMode_LOCAL_SYNC_MODE_FULL_REDACTED
	case config.LocalSyncModeMetadataUsage:
		return agentdv1.LocalSyncMode_LOCAL_SYNC_MODE_METADATA_USAGE
	default:
		return agentdv1.LocalSyncMode_LOCAL_SYNC_MODE_OFF
	}
}

// Run serves the local Connect/gRPC DaemonService and optional outbound
// ControlPlaneService tunnel, executing Arka-style phased drain on ctx cancel:
// Stop HTTP ingress, tunnel, and automatic GC before draining the kernel.
func (a *Application) Run(ctx context.Context, localOnly bool) (runErr error) {
	defer func() {
		// Drain the kernel before flushing telemetry, closing external plugins, and closing SQLite.
		drainCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := a.Kernel.Shutdown(drainCtx); err != nil {
			runErr = errors.Join(runErr, fmt.Errorf("drain kernel: %w", err))
		}
		resourceCtx, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		a.closeResources(resourceCtx)
	}()

	if a.WorkspaceGrantsEnabled {
		if err := a.Config.ValidateWorkspaceGrants(localOnly); err != nil {
			return err
		}
	}
	addr := a.Config.ListenAddr
	if strings.TrimSpace(addr) == "auto" {
		addr = a.Config.DefaultLocalSocketAddr()
	}
	ln, endpoint, err := localnet.Listen(addr)
	if err != nil {
		return fmt.Errorf("listen for local daemon API: %w", err)
	}
	defer ln.Close()
	bound := a.configureLocalEndpoint(addr, endpoint, ln.Addr())

	daemonSrv := transport.NewDaemonServer(a.Config, a.MachineID, a.Kernel).WithListenEndpoint(bound).WithEventBus(a.Bus)
	if a.PluginSupervisor != nil {
		daemonSrv.WithPluginManager(a.PluginSupervisor)
	}
	if a.Config.LocalAuth {
		token, err := localnet.EnsureLocalToken(a.Config.LocalTokenPath())
		if err != nil {
			return fmt.Errorf("enable local daemon authentication: %w", err)
		}
		daemonSrv.WithLocalAuthToken(token)
		if a.WorkspaceGrantsEnabled {
			store, _ := a.Store.(spi.WorkspaceGrantStore)
			if err := daemonSrv.EnableWorkspaceGrants(ctx, store); err != nil {
				return err
			}
		}
		a.Logger.Info("local daemon bearer authentication active")
	}

	g, gctx := errgroup.WithContext(ctx)
	if a.Config.AutoGCEnabled {
		scheduler := autoGCScheduler{config: a.Config, runGC: a.Kernel.RunGC, logger: a.Logger}
		stopGC := scheduler.start(gctx, a.Config.AutoGCInterval())
		defer stopGC()
	}
	protocols := &http.Protocols{}
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true)
	httpSrv := &http.Server{
		Protocols:         protocols,
		Handler:           daemonSrv.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return gctx },
	}

	hooks := a.Kernel.LifecycleHooks()
	hookNames := make([]string, 0, len(hooks))
	for _, hook := range hooks {
		hookNames = append(hookNames, hook.Name())
	}
	g.Go(func() error {
		a.Logger.Info("agentd listening (Connect + gRPC h2c)",
			"addr", ln.Addr().String(),
			"network", endpoint.Network,
			"profile", a.Config.Profile,
			"machine_id", a.MachineID,
			"runtimes", len(a.Runtimes.IDs()),
			"workspaces", a.Workspace.Names(),
			"hooks", hookNames,
		)
		if err := httpSrv.Serve(ln); err != nil && err != http.ErrServerClosed {
			return fmt.Errorf("local daemon server: %w", err)
		}
		return nil
	})
	g.Go(func() error {
		<-gctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := httpSrv.Shutdown(shutCtx); err != nil {
			_ = httpSrv.Close()
			return err
		}
		return nil
	})

	if !localOnly && a.Config.ControlPlaneEndpoint != "" {
		credStore := credentials.NewStore(a.Config.Profile, a.Config.DataDir)
		token, _ := credStore.Get("control_plane_token")
		tunnel := transport.NewTunnelClient(a.Config, a.MachineID, token, a.Kernel, a.Store, a.Logger).WithEventBus(a.Bus)
		g.Go(func() error {
			err := tunnel.RunLoop(gctx)
			if gctx.Err() != nil && errors.Is(err, gctx.Err()) {
				return nil
			}
			return err
		})
	}

	return g.Wait()
}

func (a *Application) configureLocalEndpoint(addr string, endpoint localnet.Endpoint, bound net.Addr) string {
	if endpoint.Network == "tcp" {
		addr = endpoint.Scheme + "://" + dialableTCPAddress(bound.String())
	}
	a.Kernel.WithLocalEndpoint(addr).WithLocalAuthEnabled(a.Config.LocalAuth)
	return addr
}

func dialableTCPAddress(addr string) string {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return addr
	}
	switch host {
	case "", "0.0.0.0":
		return net.JoinHostPort("127.0.0.1", port)
	case "::":
		return net.JoinHostPort("::1", port)
	default:
		return addr
	}
}

// Close releases telemetry, loaded plugins, storage, and the profile lock.
func (a *Application) Close() {
	shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	a.closeResources(shutCtx)
}

func (a *Application) closeResources(ctx context.Context) {
	if a.Telemetry != nil {
		_ = a.Telemetry.Shutdown(ctx)
	}
	if a.PluginSupervisor != nil {
		if err := a.PluginSupervisor.Close(ctx); err != nil && a.Logger != nil {
			a.Logger.Warn("plugin shutdown deadline reached", "error", err)
		}
	} else {
		closePlugins(a.Plugins)
		closePlugins(a.WorkspacePlugins)
		closePlugins(a.HookPlugins)
	}
	if a.Store != nil {
		_ = a.Store.Close()
	}
	if a.profileLock != nil {
		_ = a.profileLock.Close()
	}
}

func closePlugins[P interface{ Close() }](plugins []P) {
	for _, p := range plugins {
		p.Close()
	}
}
