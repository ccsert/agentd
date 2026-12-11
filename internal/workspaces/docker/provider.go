// Package docker manages companion containers with bind-mounted host workdirs.
// Built-in runtime processes continue to run on the host.
package docker

import (
	"context"
	"crypto/sha256"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode"

	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

var _ spi.WorkspaceProvider = (*Provider)(nil)
var _ spi.WorkspaceCleaner = (*Provider)(nil)

// Options configures the host workspace root and Docker CLI defaults.
type Options struct {
	WorkspacesDir      string
	AllowedHostRoots   []string
	DefaultImage       string
	DockerBinary       string
	DefaultNetworkMode string
}

// Provider prepares a host working directory and a persistent companion container
// per session. The returned Path is the host path used by built-in runtimes.
type Provider struct {
	workspacesDir      string
	owner              string
	allowedHostRoots   []string
	defaultImage       string
	dockerBin          string
	defaultNetworkMode string
	dockerPrefixArgs   []string // Lets tests re-exec the test binary as Docker.
	mu                 sync.Mutex
	sessions           map[string]*sessionLock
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
		opts.DefaultNetworkMode = "none"
	}
	if strings.TrimSpace(opts.WorkspacesDir) != "" {
		if abs, err := filepath.Abs(opts.WorkspacesDir); err == nil {
			opts.WorkspacesDir = abs
		}
	}
	return &Provider{
		workspacesDir:      opts.WorkspacesDir,
		owner:              shortHash(opts.WorkspacesDir),
		allowedHostRoots:   slices.Clone(opts.AllowedHostRoots),
		defaultImage:       strings.TrimSpace(opts.DefaultImage),
		dockerBin:          opts.DockerBinary,
		defaultNetworkMode: strings.TrimSpace(opts.DefaultNetworkMode),
		sessions:           make(map[string]*sessionLock),
	}
}

func (*Provider) Name() string                 { return "docker" }
func (*Provider) Mode() agentdv1.WorkspaceMode { return agentdv1.WorkspaceMode_WORKSPACE_MODE_DOCKER }

type containerSpec struct {
	image, workdir, network string
}

var imageReference = regexp.MustCompile(`^[a-zA-Z0-9\[][a-zA-Z0-9._:/@\[\]-]*$`)

func (p *Provider) validate(spec *agentdv1.WorkspaceSpec) (containerSpec, error) {
	var cfg containerSpec
	if spec == nil {
		return cfg, errors.New("workspace spec is required")
	}
	cfg.image = strings.TrimSpace(spec.GetContainerImage())
	if cfg.image == "" {
		cfg.image = p.defaultImage
	}
	if cfg.image == "" {
		return cfg, errors.New("workspace.container_image is required for docker")
	}
	if !imageReference.MatchString(cfg.image) {
		return cfg, errors.New("workspace.container_image is invalid")
	}

	cfg.workdir = strings.TrimSpace(spec.GetContainerWorkdir())
	if cfg.workdir == "" {
		cfg.workdir = "/workspace"
	}
	if !path.IsAbs(cfg.workdir) || slices.Contains(strings.Split(cfg.workdir, "/"), "..") || hasControl(cfg.workdir) {
		return cfg, errors.New("workspace.container_workdir must be an absolute POSIX path without parent segments or control characters")
	}
	cfg.workdir = path.Clean(cfg.workdir)

	cfg.network = strings.TrimSpace(spec.GetNetworkMode())
	if cfg.network == "" {
		cfg.network = p.defaultNetworkMode
	}
	if cfg.network != "none" && cfg.network != "bridge" {
		return cfg, errors.New("workspace.network_mode must be none or bridge")
	}
	seen := make(map[string]struct{})
	for key, value := range spec.GetEnvVars() {
		if strings.TrimSpace(key) == "" || strings.Contains(key, "=") || hasControl(key) || strings.ContainsRune(value, 0) {
			return cfg, errors.New("workspace.env_vars contains an invalid entry")
		}
		if configuresDockerProcess(key) {
			return cfg, errors.New("workspace.env_vars cannot override Docker CLI or host process settings")
		}
		if runtime.GOOS == "windows" {
			name := strings.ToUpper(key)
			if _, duplicate := seen[name]; duplicate {
				return cfg, errors.New("workspace.env_vars contains duplicate names on Windows")
			}
			seen[name] = struct{}{}
		}
	}
	return cfg, nil
}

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
	cfg, err := p.validate(spec)
	if err != nil {
		return empty, err
	}
	defer p.lockSession(key)()
	if err := ctx.Err(); err != nil {
		return empty, err
	}

	name := "agentd-ws-" + key
	current, err := p.inspect(ctx, name, sessionID)
	if err != nil {
		return empty, err
	}
	workspace, err := p.prepareHost(ctx, key, current.id != "", spec)
	if err != nil {
		return empty, err
	}
	mount, err := bindMount(workspace.Path, cfg.workdir)
	if err != nil {
		return empty, err
	}
	// A running container keeps its original bind mount and settings.
	identity := shortHash(strings.Join([]string{mount, cfg.image, cfg.network}, "\x00"))
	if current.id != "" && current.workspace != identity {
		return empty, errors.New("Docker container settings differ from the session workspace")
	}

	if !current.running {
		defer func() {
			if prepareErr != nil {
				prepareErr = errors.Join(prepareErr, p.cleanupFailedPrepare(ctx, name, sessionID, identity))
			}
		}()
	}
	if current.id == "" {
		if err := p.create(ctx, name, sessionID, cfg, mount, identity, spec.GetEnvVars()); err != nil {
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
	workspace.Driver = p.Name()
	workspace.ContainerID = current.id
	workspace.ContainerWorkdir = cfg.workdir
	slog.InfoContext(ctx, "Docker companion workspace ready; built-in runtimes run on the host",
		"workspace_mode", p.Name(), "container_role", "companion", "builtin_runtime_location", "host")
	return workspace, nil
}

func (p *Provider) cleanupFailedPrepare(ctx context.Context, name, sessionID, identity string) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	state, err := p.inspect(ctx, name, sessionID)
	if err != nil || state.id == "" || state.workspace != identity {
		return err
	}
	_, _, err = p.command(ctx, nil, "rm", "-f", state.id)
	return err
}

// Cleanup removes the session container. The host workspace remains available.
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

type containerState struct {
	id, workspace string
	running       bool
}

var containerID = regexp.MustCompile(`^[0-9a-f]{64}$`)

func (p *Provider) inspect(ctx context.Context, name, sessionID string) (containerState, error) {
	const format = "{{.Id}}|{{.State.Running}}|{{json .Config.Labels}}"
	var state containerState
	out, stderr, err := p.command(ctx, nil, "inspect", "--type", "container", "--format", format, name)
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) && containerAbsent(stderr, name) {
			return state, nil
		}
		return state, fmt.Errorf("inspect Docker container: %w", err)
	}
	fields := strings.SplitN(strings.TrimSpace(out), "|", 3)
	var labels map[string]string
	if len(fields) != 3 || !containerID.MatchString(fields[0]) || (fields[1] != "true" && fields[1] != "false") ||
		json.Unmarshal([]byte(fields[2]), &labels) != nil {
		return state, errors.New("invalid Docker inspect response")
	}
	// Container names are global to a Docker daemon, including across profiles.
	if labels["agentd.managed"] != "true" || labels["agentd.session"] != sessionID || labels["agentd.owner"] != p.owner {
		return state, errors.New("Docker container is not owned by this session")
	}
	return containerState{id: fields[0], running: fields[1] == "true", workspace: labels["agentd.workspace"]}, nil
}

func containerAbsent(stderr, name string) bool {
	switch strings.TrimSpace(stderr) {
	case "Error: No such object: " + name, "Error: No such container: " + name,
		"Error response from daemon: No such container: " + name:
		return true
	default:
		return false
	}
}

func (p *Provider) create(ctx context.Context, name, sessionID string, cfg containerSpec, mount, identity string, env map[string]string) error {
	args := []string{
		"run", "-d", "--name", name, "--label", "agentd.managed=true", "--label", "agentd.session=" + sessionID,
		"--label", "agentd.owner=" + p.owner, "--label", "agentd.workspace=" + identity,
		"--network", cfg.network, "--cap-drop", "ALL",
		"--security-opt", "no-new-privileges:true", "--workdir", cfg.workdir, "--mount", mount,
	}
	processEnv := os.Environ()
	for _, key := range slices.Sorted(maps.Keys(env)) {
		args = append(args, "-e", key)
		processEnv = append(processEnv, key+"="+env[key])
	}
	args = append(args, cfg.image, "sleep", "infinity")
	if _, _, err := p.command(ctx, processEnv, args...); err != nil {
		return fmt.Errorf("run Docker container: %w", err)
	}
	return nil
}

func bindMount(hostDir, containerDir string) (string, error) {
	if hasControl(hostDir) {
		return "", errors.New("Docker host workspace path contains control characters")
	}
	var record strings.Builder
	writer := csv.NewWriter(&record)
	if err := writer.Write([]string{"type=bind", "source=" + hostDir, "target=" + containerDir}); err != nil {
		return "", fmt.Errorf("encode Docker bind mount: %w", err)
	}
	writer.Flush()
	return strings.TrimSuffix(record.String(), "\n"), writer.Error()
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
