// Package docker manages container-isolated runtime sandboxes with bind-mounted
// workspaces, per-run staging, resource limits, and in-container process exec.
package docker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode"

	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

var (
	_ spi.WorkspaceProvider    = (*Provider)(nil)
	_ spi.WorkspaceCleaner     = (*Provider)(nil)
	_ spi.SandboxProvisioner   = (*Provider)(nil)
	_ spi.SandboxIdleReclaimer = (*Provider)(nil)
)

// Options configures host workspace roots and Docker sandbox policies.
type Options struct {
	WorkspacesDir         string
	AllowedHostRoots      []string
	DefaultImage          string
	AllowedImages         []string
	DockerBinary          string
	DefaultRuntime        string
	AllowedRuntimes       []string
	DefaultNetworkMode    string
	AllowedNetworks       []string
	AllowHostGateway      bool
	ContainerUser         string
	MaxMemoryMB           int64
	MaxCPUs               float64
	MaxPidsLimit          int32
	DefaultMemoryMB       int64
	DefaultCPUs           float64
	DefaultPidsLimit      int32
	MaxSandboxContainers  int
	DefaultSessionIdleTTL time.Duration
	ProxyEnv              map[string]string
	CABundlePath          string
}

// Provider prepares isolated container sandboxes where built-in runtimes
// execute inside the container via spi.SandboxExecutor.
type Provider struct {
	workspacesDir         string
	owner                 string
	allowedHostRoots      []string
	defaultImage          string
	allowedImages         []string
	dockerBin             string
	defaultRuntime        string
	allowedRuntimes       []string
	defaultNetworkMode    string
	allowedNetworks       []string
	allowHostGateway      bool
	containerUser         string
	maxMemoryMB           int64
	maxCPUs               float64
	maxPidsLimit          int32
	defaultMemoryMB       int64
	defaultCPUs           float64
	defaultPidsLimit      int32
	maxContainers         int
	defaultSessionIdleTTL time.Duration
	proxyEnv              map[string]string
	caBundlePath          string
	dockerPrefixArgs      []string // Lets tests re-exec the test binary as Docker.

	mu               sync.Mutex
	sessions         map[string]*sessionLock
	activeContainers map[string]activeEntry
	idleSessions     map[string]sessionEntry
	standbys         map[string]standbyEntry
	pendingCreates   int
	probeCache       map[string]imageProbeCacheEntry
}

type activeEntry struct {
	lifecycle agentdv1.SandboxLifecycleMode
	sessionID string
	idleTTL   time.Duration
}

type sessionLock struct {
	mu   sync.Mutex
	refs int
}

func New(workspacesDir string, allowedHostRoots []string) *Provider {
	return NewWithOptions(Options{WorkspacesDir: workspacesDir, AllowedHostRoots: allowedHostRoots})
}

func NewWithOptions(opts Options) *Provider {
	if opts.DockerBinary == "" {
		opts.DockerBinary = "docker"
	}
	if strings.TrimSpace(opts.DefaultNetworkMode) == "" {
		opts.DefaultNetworkMode = "bridge"
	}
	if opts.DefaultMemoryMB <= 0 {
		opts.DefaultMemoryMB = 2048
	}
	if opts.DefaultCPUs <= 0 {
		opts.DefaultCPUs = 2.0
	}
	if opts.DefaultPidsLimit <= 0 {
		opts.DefaultPidsLimit = 256
	}
	if opts.DefaultSessionIdleTTL <= 0 {
		opts.DefaultSessionIdleTTL = 5 * time.Minute
	}
	if strings.TrimSpace(opts.WorkspacesDir) != "" {
		if abs, err := filepath.Abs(opts.WorkspacesDir); err == nil {
			opts.WorkspacesDir = abs
		}
	}
	return &Provider{
		workspacesDir:         opts.WorkspacesDir,
		owner:                 shortHash(opts.WorkspacesDir),
		allowedHostRoots:      slices.Clone(opts.AllowedHostRoots),
		defaultImage:          strings.TrimSpace(opts.DefaultImage),
		allowedImages:         slices.Clone(opts.AllowedImages),
		dockerBin:             opts.DockerBinary,
		defaultRuntime:        strings.TrimSpace(opts.DefaultRuntime),
		allowedRuntimes:       slices.Clone(opts.AllowedRuntimes),
		defaultNetworkMode:    strings.TrimSpace(opts.DefaultNetworkMode),
		allowedNetworks:       slices.Clone(opts.AllowedNetworks),
		allowHostGateway:      opts.AllowHostGateway,
		containerUser:         strings.TrimSpace(opts.ContainerUser),
		maxMemoryMB:           opts.MaxMemoryMB,
		maxCPUs:               opts.MaxCPUs,
		maxPidsLimit:          opts.MaxPidsLimit,
		defaultMemoryMB:       opts.DefaultMemoryMB,
		defaultCPUs:           opts.DefaultCPUs,
		defaultPidsLimit:      opts.DefaultPidsLimit,
		maxContainers:         opts.MaxSandboxContainers,
		defaultSessionIdleTTL: opts.DefaultSessionIdleTTL,
		proxyEnv:              maps.Clone(opts.ProxyEnv),
		caBundlePath:          strings.TrimSpace(opts.CABundlePath),
		sessions:              make(map[string]*sessionLock),
		activeContainers:      make(map[string]activeEntry),
		idleSessions:          make(map[string]sessionEntry),
		standbys:              make(map[string]standbyEntry),
		probeCache:            make(map[string]imageProbeCacheEntry),
	}
}

func (*Provider) Name() string                 { return "docker" }
func (*Provider) Mode() agentdv1.WorkspaceMode { return agentdv1.WorkspaceMode_WORKSPACE_MODE_DOCKER }

// docker run -e reads the named value from the CLI process. Keep settings
// that can change binary loading, credentials or daemon routing operator-owned.
func configuresDockerProcess(key string) bool {
	key = strings.ToUpper(key)
	for _, prefix := range []string{"DOCKER_", "COMPOSE_", "LD_", "DYLD_", "SSH_", "GIT_", "XDG_", "SSL_CERT_", "MALLOC_"} {
		if strings.HasPrefix(key, prefix) {
			return true
		}
	}
	switch key {
	case "PATH", "PATHEXT", "HOME", "USERPROFILE", "APPDATA", "LOCALAPPDATA", "SYSTEMROOT", "WINDIR",
		"HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY", "ALL_PROXY", "GODEBUG", "BASH_ENV", "ENV", "GLIBC_TUNABLES",
		"TMPDIR", "TMP", "TEMP", "COMSPEC", "__COMPAT_LAYER":
		return true
	}
	return false
}

func (p *Provider) Prepare(ctx context.Context, sessionID string, spec *agentdv1.WorkspaceSpec) (_ spi.PreparedWorkspace, prepareErr error) {
	var empty spi.PreparedWorkspace
	key, err := sessionKey(sessionID)
	if err != nil {
		return empty, err
	}
	staging, hasStaging := spi.SandboxStagingFromContext(ctx)
	cfg, err := p.validate(spec, staging)
	if err != nil {
		return empty, err
	}
	defer p.lockSession(key)()
	if err := ctx.Err(); err != nil {
		return empty, err
	}

	perRun := cfg.lifecycle == agentdv1.SandboxLifecycleMode_SANDBOX_LIFECYCLE_MODE_PER_RUN
	name := "agentd-ws-" + key
	if perRun && hasStaging && staging.RunID != "" {
		name = "agentd-sb-" + shortHash(staging.RunID)
	}

	current, err := p.inspect(ctx, name, sessionID)
	if err != nil {
		return empty, err
	}
	workspace, err := p.prepareHost(ctx, key, current.id != "", spec)
	if err != nil {
		return empty, err
	}
	mounts, mountFingerprint, err := p.buildMounts(workspace.Path, cfg, staging, hasStaging)
	if err != nil {
		return empty, err
	}
	identity := shortHash(strings.Join([]string{mountFingerprint, cfg.image, cfg.network, cfg.ociRuntime, cfg.user}, "\x00"))
	if current.id != "" {
		if cfg.forceNew {
			if _, stderr, rmErr := p.command(ctx, nil, "rm", "-f", current.id); rmErr != nil {
				var exitErr *exec.ExitError
				if !errors.As(rmErr, &exitErr) || !containerAbsent(stderr, current.id) {
					return empty, fmt.Errorf("replace existing Docker container: %w", rmErr)
				}
			}
			p.mu.Lock()
			delete(p.idleSessions, current.id)
			delete(p.activeContainers, current.id)
			p.mu.Unlock()
			current = containerState{}
		} else if current.workspace != identity {
			return empty, errors.New("Docker container settings differ from the session workspace")
		}
	}

	reserved := false
	if current.id == "" {
		if err := p.reserveContainerSlot(ctx); err != nil {
			return empty, err
		}
		reserved = true
		defer func() {
			if reserved {
				p.mu.Lock()
				p.pendingCreates--
				p.mu.Unlock()
			}
		}()
	}

	if !current.running {
		defer func() {
			if prepareErr != nil {
				prepareErr = errors.Join(prepareErr, p.cleanupFailedPrepare(ctx, name, sessionID, identity))
			}
		}()
	}
	if current.id == "" {
		if err := p.create(ctx, name, sessionID, staging.RunID, cfg, mounts, identity, spec.GetEnvVars(), hasStaging); err != nil {
			return empty, err
		}
	} else if !current.running {
		if _, _, err := p.command(ctx, nil, "start", name); err != nil {
			return empty, fmt.Errorf("start Docker container: %w", err)
		}
	}
	if !current.running {
		current, err = p.inspect(ctx, name, sessionID)
		if err != nil {
			return empty, err
		}
		if !current.running || current.workspace != identity {
			return empty, errors.New("Docker container did not reach the expected running state")
		}
	}

	p.mu.Lock()
	if reserved {
		p.pendingCreates--
		reserved = false
	}
	delete(p.idleSessions, current.id)
	p.activeContainers[current.id] = activeEntry{
		lifecycle: cfg.lifecycle,
		sessionID: sessionID,
		idleTTL:   time.Duration(cfg.idleTTLSeconds) * time.Second,
	}
	p.mu.Unlock()

	workspace.Driver = p.Name()
	workspace.ContainerID = current.id
	workspace.ContainerWorkdir = cfg.workdir
	workspace.Sandbox = &containerExecutor{
		provider:    p,
		containerID: current.id,
		workdir:     cfg.workdir,
		user:        cfg.user,
		staging:     staging,
	}
	slog.InfoContext(ctx, "Docker isolated runtime sandbox ready",
		"workspace_mode", p.Name(), "container_id", current.id[:min(12, len(current.id))],
		"oci_runtime", cfg.ociRuntime, "network", cfg.network, "lifecycle", cfg.lifecycle.String())
	return workspace, nil
}

// Cleanup removes PER_RUN containers immediately, or parks PER_SESSION
// containers for bounded idle retention until ReclaimIdle or shutdown.
func (p *Provider) Cleanup(ctx context.Context, sessionID string, prepared spi.PreparedWorkspace) error {
	key, err := sessionKey(sessionID)
	if err != nil {
		return err
	}
	id := prepared.ContainerID
	if !containerID.MatchString(id) {
		return errors.New("prepared workspace has no valid Docker container ID")
	}
	defer p.lockSession(key)()

	p.mu.Lock()
	entry, tracked := p.activeContainers[id]
	delete(p.activeContainers, id)
	if tracked && entry.lifecycle == agentdv1.SandboxLifecycleMode_SANDBOX_LIFECYCLE_MODE_PER_SESSION && entry.idleTTL > 0 {
		p.idleSessions[id] = sessionEntry{
			containerID: id, sessionID: sessionID, idleSince: time.Now(), idleTTL: entry.idleTTL,
		}
		p.mu.Unlock()
		return nil
	}
	delete(p.idleSessions, id)
	p.mu.Unlock()

	current, err := p.inspect(ctx, id, sessionID)
	if err != nil || current.id == "" {
		return err
	}
	if current.id != id {
		return errors.New("Docker inspect returned a different container ID")
	}
	_, stderr, err := p.command(ctx, nil, "rm", "-f", id)
	if err != nil {
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) || !containerAbsent(stderr, id) {
			return fmt.Errorf("remove Docker container: %w", err)
		}
	}
	return nil
}

func (p *Provider) lockSession(key string) func() {
	p.mu.Lock()
	lock := p.sessions[key]
	if lock == nil {
		lock = &sessionLock{}
		p.sessions[key] = lock
	}
	lock.refs++
	p.mu.Unlock()
	lock.mu.Lock()
	return func() {
		lock.mu.Unlock()
		p.mu.Lock()
		lock.refs--
		if lock.refs == 0 {
			delete(p.sessions, key)
		}
		p.mu.Unlock()
	}
}

func sessionKey(sessionID string) (string, error) {
	if strings.TrimSpace(sessionID) == "" || hasControl(sessionID) {
		return "", errors.New("session ID is required and cannot contain control characters")
	}
	return shortHash(sessionID), nil
}

func shortHash(value string) string {
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:8])
}

func hasControl(value string) bool { return strings.ContainsFunc(value, unicode.IsControl) }
