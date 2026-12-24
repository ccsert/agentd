package spi

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"strings"
	"time"
	"unicode"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

// SandboxStagingKind identifies one pre-mounted per-run staging directory
// inside an isolated execution sandbox.
type SandboxStagingKind string

const (
	SandboxStagingConfig  SandboxStagingKind = "cfg"
	SandboxStagingSkills  SandboxStagingKind = "skills"
	SandboxStagingSession SandboxStagingKind = "session"
	SandboxStagingTmp     SandboxStagingKind = "tmp"
)

// SandboxProcessSpec describes a command launched inside an isolated sandbox.
type SandboxProcessSpec struct {
	Binary string
	Args   []string
	// Dir is an in-sandbox POSIX working directory. Empty defaults to Workdir().
	Dir string
	// Env carries per-process environment variables passed without exposing
	// values in host argv.
	Env map[string]string
}

// ManagedProcess wraps a running process executing inside a sandbox.
type ManagedProcess interface {
	Stdin() io.WriteCloser
	Stdout() io.ReadCloser
	Stderr() io.ReadCloser
	Wait() error
	Terminate(grace time.Duration) agentdv1.CleanupState
}

// SandboxExecutor is attached to PreparedWorkspace and OpenRequest when a
// workspace provider isolates runtime execution inside a container or sandbox.
type SandboxExecutor interface {
	Workdir() string
	ResolveStaging(kind SandboxStagingKind) (hostDir, sandboxDir string, err error)
	StartProcess(ctx context.Context, spec SandboxProcessSpec) (ManagedProcess, error)
}

// SandboxAwareDriver is optionally implemented by RuntimeDrivers that support
// launching inside an isolated SandboxExecutor. Drivers not implementing this
// interface (or returning false) are rejected fail-closed for sandbox runs.
type SandboxAwareDriver interface {
	SupportsSandboxExecution() bool
}

// SupportsSandbox reports whether driver explicitly supports in-sandbox execution.
func SupportsSandbox(driver RuntimeDriver) bool {
	aware, ok := driver.(SandboxAwareDriver)
	return ok && aware.SupportsSandboxExecution()
}

// SandboxStagingPaths carries kernel-allocated host directories and policy
// constraints to a SandboxProvisioner/WorkspaceProvider before container start.
type SandboxStagingPaths struct {
	RunID           string
	ConfigDir       string
	SkillsDir       string
	SessionDir      string
	TmpDir          string
	SkillsReadOnly  bool
	AllowedImages   []string
	AllowedRuntimes []string
}

type sandboxStagingContextKey struct{}

// WithSandboxStaging attaches per-run sandbox staging directories to ctx.
func WithSandboxStaging(ctx context.Context, staging SandboxStagingPaths) context.Context {
	return context.WithValue(ctx, sandboxStagingContextKey{}, staging)
}

// SandboxStagingFromContext retrieves pre-allocated sandbox staging paths.
func SandboxStagingFromContext(ctx context.Context) (SandboxStagingPaths, bool) {
	v, ok := ctx.Value(sandboxStagingContextKey{}).(SandboxStagingPaths)
	return v, ok
}

// SandboxProvisionRequest asks a sandbox provider to pre-pull an image or
// prepare standby isolated containers with a bounded TTL.
type SandboxProvisionRequest struct {
	RuntimeID        string
	ContainerImage   string
	ContainerRuntime string
	Count            int
	TTL              time.Duration
	PullIfMissing    bool
}

// SandboxProvisionResult reports the outcome of a provisioning command.
type SandboxProvisionResult struct {
	Accepted      bool
	PreparedCount int
	Message       string
}

// SandboxRuntimeProbe reports a runtime binary discovered inside a sandbox image.
type SandboxRuntimeProbe struct {
	RuntimeID   string
	Installed   bool
	Version     string
	Executable  string
	ImageDigest string
	ProbeError  string
}

// SandboxProvisioner is optionally implemented by WorkspaceProviders that
// manage isolated execution sandboxes (such as Docker containers or plugins).
type SandboxProvisioner interface {
	Provision(ctx context.Context, req SandboxProvisionRequest) (SandboxProvisionResult, error)
	ReapOrphans(ctx context.Context, activeContainerIDs map[string]struct{}) (int, error)
	SandboxMetrics(ctx context.Context) (active, limit int, supportedRuntimes []string)
	ProbeImageRuntimes(ctx context.Context, image string, runtimeIDs []string) ([]SandboxRuntimeProbe, error)
	DefaultSandboxImage() string
	CloseSandboxes(ctx context.Context) error
}

// SandboxIdleReclaimer is optionally implemented by sandbox providers that
// support evicting idle PER_SESSION containers while preserving host storage.
type SandboxIdleReclaimer interface {
	ReclaimIdle(ctx context.Context, now time.Time) (int, error)
}

// SandboxScopeHash computes a safe, fixed-length directory hash for an opaque
// sandbox scope key (sandbox_scope_id or session_id).
func SandboxScopeHash(scopeKey string) (string, error) {
	trimmed := strings.TrimSpace(scopeKey)
	if trimmed == "" || len(trimmed) > 256 || strings.ContainsFunc(trimmed, unicode.IsControl) {
		return "", errors.New("sandbox scope identifier is empty or contains invalid characters")
	}
	sum := sha256.Sum256([]byte(trimmed))
	return hex.EncodeToString(sum[:16]), nil
}
