package app

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/pluginmgr"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type pluginGeneration struct {
	number    int64
	name      string
	kind      pb.PluginKind
	manifest  pluginManifest
	record    pluginmgr.CachedLoadRecord
	options   []*pb.PluginOptionState
	drivers   map[string]spi.RuntimeDriver
	providers map[string]spi.WorkspaceProvider
	hook      spi.LifecycleHook
	closeFn   func()
	client    pluginClient

	useMu    sync.Mutex
	active   atomic.Int32
	draining atomic.Bool
	closed   bool
	zeroCh   chan struct{}
}

type pluginDecision struct {
	state pb.PluginLifecycleState
	err   string
}

// PluginSupervisor owns the registered external generations and their drains.
type PluginSupervisor struct {
	cfg       config.Config
	kernel    *core.Kernel
	runtimes  *spi.RuntimeRegistry
	workspace *spi.WorkspaceRegistry

	reloadMu     sync.Mutex // Serializes reload, status snapshots and deregistration.
	next         int64
	live         map[string]*pluginGeneration
	decisions    map[string]pluginDecision
	declarations pluginDeclarations
	secrets      []string

	drainMu sync.Mutex
	drains  map[int64]*pluginGeneration
	wg      sync.WaitGroup

	cancelMu     sync.Mutex
	cancelReload context.CancelFunc
	stopCh       <-chan struct{}
	stop         context.CancelFunc
	closeOnce    sync.Once
	done         chan struct{}
}

var _ spi.PluginManager = (*PluginSupervisor)(nil)

func newPluginSupervisor(app *Application) *PluginSupervisor {
	stopCtx, stop := context.WithCancel(context.Background())
	return &PluginSupervisor{
		cfg: app.Config, kernel: app.Kernel, runtimes: app.Runtimes, workspace: app.Workspace,
		live: make(map[string]*pluginGeneration), decisions: make(map[string]pluginDecision),
		drains: make(map[int64]*pluginGeneration),
		stopCh: stopCtx.Done(), stop: stop, done: make(chan struct{}),
	}
}

func (s *PluginSupervisor) ListPlugins(ctx context.Context) (*pb.ListPluginsResponse, error) {
	s.reloadMu.Lock()
	defer s.reloadMu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	plugins, err := s.statuses()
	return &pb.ListPluginsResponse{Plugins: plugins}, err
}

func (s *PluginSupervisor) statuses() ([]*pb.PluginRuntimeStatus, error) {
	views, readErr, _ := pluginmgr.InspectAll(s.cfg)
	byName := make(map[string]*pb.PluginRuntimeStatus)
	var out []*pb.PluginRuntimeStatus
	for _, view := range views {
		status := view.Status
		switch status.Kind {
		case pb.PluginKind_PLUGIN_KIND_ACP_MANIFEST:
			if s.declarations.drivers[status.Name] != nil {
				status.State = pb.PluginLifecycleState_PLUGIN_LIFECYCLE_STATE_LOADED
			}
		case pb.PluginKind_PLUGIN_KIND_HOOK_MANIFEST:
			if s.declarations.hooks[status.Name] != nil {
				status.State = pb.PluginLifecycleState_PLUGIN_LIFECYCLE_STATE_LOADED
			}
		default:
			byName[status.Name] = status
			continue
		}
		out = append(out, status)
	}
	baseStatus := func(name string) *pb.PluginRuntimeStatus {
		if status := byName[name]; status != nil {
			return status
		}
		status := &pb.PluginRuntimeStatus{Name: name, Kind: pluginmgr.PluginKindFromName(name)}
		byName[name] = status
		return status
	}
	for name, decision := range s.decisions {
		status := baseStatus(name)
		status.State, status.LastError = decision.state, decision.err
	}
	for name, g := range s.live {
		base := baseStatus(name)
		if s.decisions[name].state == pb.PluginLifecycleState_PLUGIN_LIFECYCLE_STATE_FAILED {
			out = append(out, proto.CloneOf(base))
		}
		out = append(out, g.status(base, pb.PluginLifecycleState_PLUGIN_LIFECYCLE_STATE_LOADED))
		delete(byName, name)
	}
	s.drainMu.Lock()
	for _, g := range s.drains {
		base := byName[g.name]
		if base == nil {
			base = &pb.PluginRuntimeStatus{Name: g.name, Kind: g.kind}
		}
		out = append(out, g.status(base, pb.PluginLifecycleState_PLUGIN_LIFECYCLE_STATE_DRAINING))
	}
	s.drainMu.Unlock()
	out = append(out, slices.Collect(maps.Values(byName))...)
	slices.SortFunc(out, comparePluginStatus)
	for _, status := range out {
		s.sanitizeStatus(status)
	}
	return out, readErr
}

func comparePluginStatus(a, b *pb.PluginRuntimeStatus) int {
	if order := strings.Compare(a.Name, b.Name); order != 0 {
		return order
	}
	if a.Generation > b.Generation {
		return -1
	}
	if a.Generation < b.Generation {
		return 1
	}
	return int(a.Kind - b.Kind)
}

func (g *pluginGeneration) status(base *pb.PluginRuntimeStatus, state pb.PluginLifecycleState) *pb.PluginRuntimeStatus {
	status := proto.CloneOf(base)
	status.State, status.Generation, status.ActiveUses = state, g.number, g.active.Load()
	status.ApiVersion, status.PluginVersion = g.record.APIVersion, g.record.PluginVersion
	status.LastError = ""
	status.Sha256 = g.record.SHA256
	status.Capabilities = slices.Clone(g.record.Capabilities)
	status.OptionSchemas = pluginmgr.MergeSchemas(g.record.OptionSchemas)
	status.Options = make([]*pb.PluginOptionState, 0, len(g.options))
	for _, option := range g.options {
		status.Options = append(status.Options, proto.CloneOf(option))
	}
	status.LoadedAt = timestamppb.New(g.record.LoadedAt)
	return status
}

func (s *PluginSupervisor) retire(g *pluginGeneration, timeout time.Duration) bool {
	if !g.beginDrain() {
		g.Close()
		return false
	}
	s.drainMu.Lock()
	s.drains[g.number] = g
	s.drainMu.Unlock()
	s.wg.Go(func() { s.drain(g, timeout) })
	return true
}

func (s *PluginSupervisor) drain(g *pluginGeneration, timeout time.Duration) {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-g.zeroCh:
	case <-timer.C:
	case <-s.stopCh:
	}
	g.Close()
	s.drainMu.Lock()
	delete(s.drains, g.number)
	s.drainMu.Unlock()
}

// Close stops accepting reloads and forces every generation to exit. Cleanup
// continues if the caller's shutdown deadline expires.
func (s *PluginSupervisor) Close(ctx context.Context) error {
	s.closeOnce.Do(func() {
		s.cancelMu.Lock()
		s.stop()
		if s.cancelReload != nil {
			s.cancelReload()
		}
		s.cancelMu.Unlock()
		go s.finishClose()
	})
	select {
	case <-s.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *PluginSupervisor) finishClose() {
	defer close(s.done)
	s.reloadMu.Lock()
	for _, g := range s.live {
		s.swap(g.name, nil)
		g.beginDrain()
		s.wg.Go(g.Close)
	}
	s.reloadMu.Unlock()
	s.wg.Wait()
}

func (s *PluginSupervisor) registerSecrets(secrets ...string) {
	for _, secret := range secrets {
		if secret != "" && !slices.Contains(s.secrets, secret) {
			s.secrets = append(s.secrets, secret)
		}
	}
	// Retain earlier values for workspace data and diagnostics created by a
	// prior generation. The kernel also updates redactors for in-flight runs.
	if len(secrets) > 0 {
		slices.SortFunc(s.secrets, func(a, b string) int { return len(b) - len(a) })
		s.kernel.ReplaceGlobalSecrets(s.secrets...)
	}
}

func (s *PluginSupervisor) scrub(value string) string {
	if len(s.secrets) > 0 {
		replacements := []string{"[REDACTED]", "[REDACTED]"}
		for _, secret := range s.secrets {
			replacements = append(replacements, secret, "[REDACTED]")
		}
		value = strings.NewReplacer(replacements...).Replace(value)
	}
	value, _ = core.NewRedactor().Scrub(value)
	return value
}

func (s *PluginSupervisor) sanitizeStatus(status *pb.PluginRuntimeStatus) {
	status.LastError = s.scrub(status.LastError)
	for _, option := range status.Options {
		if option.Secret {
			option.Value = ""
		} else {
			option.Value = s.scrub(option.Value)
		}
	}
	for _, schema := range status.OptionSchemas {
		schema.Description = s.scrub(schema.Description)
		if schema.Secret {
			schema.AllowedValues = nil
			schema.DefaultValue = ""
			continue
		}
		schema.DefaultValue = s.scrub(schema.DefaultValue)
		for i, allowed := range schema.AllowedValues {
			schema.AllowedValues[i] = s.scrub(allowed)
		}
	}
}

func (s *PluginSupervisor) sanitizedError(err error) error {
	if err == nil {
		return nil
	}
	return errors.New(s.scrub(err.Error()))
}

func (s *PluginSupervisor) loadError(name string, cached pluginmgr.CachedLoadRecord, err error) error {
	return s.loadErrorWithSchemas(name, cached, nil, err)
}

func (s *PluginSupervisor) loadErrorWithSchemas(name string, cached pluginmgr.CachedLoadRecord, schemas []*pb.PluginOptionSchema, err error) error {
	message := s.scrub(fmt.Sprintf("plugin %s: %v", name, err))
	s.decisions[name] = pluginDecision{pb.PluginLifecycleState_PLUGIN_LIFECYCLE_STATE_FAILED, message}
	cached.LastError = message
	if len(schemas) > 0 {
		// Make newly discovered options configurable after a failed handshake.
		// The live generation continues to report the options it started with.
		learned := cached
		learned.OptionSchemas = schemas
		if saveErr := pluginmgr.RecordLastLoaded(s.cfg, name, learned); saveErr == nil {
			return errors.New(message)
		}
	}
	if saveErr := pluginmgr.RecordLastLoaded(s.cfg, name, cached); saveErr != nil {
		return errors.Join(errors.New(message), s.sanitizedError(fmt.Errorf("record plugin load: %w", saveErr)))
	}
	return errors.New(message)
}
