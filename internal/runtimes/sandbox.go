package runtimes

import (
	"fmt"
	"io"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

// MapSandboxPath translates a host path inside the named staging directory into
// its POSIX path inside the isolated sandbox container.
func MapSandboxPath(sb spi.SandboxExecutor, kind spi.SandboxStagingKind, hostPath string) (string, error) {
	if sb == nil || hostPath == "" {
		return hostPath, nil
	}
	hostBase, sandboxBase, err := sb.ResolveStaging(kind)
	if err != nil {
		return "", err
	}
	absBase, err := resolveRealPath(hostBase)
	if err != nil {
		return "", err
	}
	absTarget, err := resolveRealPath(hostPath)
	if err != nil {
		return "", err
	}
	rel, err := filepath.Rel(absBase, absTarget)
	if err != nil {
		return "", err
	}
	if rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("path %q is outside sandbox %s staging directory", hostPath, kind)
	}
	if rel == "." {
		return path.Clean(sandboxBase), nil
	}
	return path.Join(sandboxBase, filepath.ToSlash(rel)), nil
}

// ResolveSandboxPathToHost translates a POSIX path inside the named container
// staging directory back into its corresponding host path.
func ResolveSandboxPathToHost(sb spi.SandboxExecutor, kind spi.SandboxStagingKind, sandboxPath string) (string, error) {
	if sb == nil || sandboxPath == "" {
		return sandboxPath, nil
	}
	hostBase, sandboxBase, err := sb.ResolveStaging(kind)
	if err != nil {
		return "", err
	}
	cleanBase := path.Clean(sandboxBase)
	cleanTarget := path.Clean(sandboxPath)
	if cleanTarget == cleanBase {
		return resolveRealPath(hostBase)
	}
	prefix := cleanBase + "/"
	if !strings.HasPrefix(cleanTarget, prefix) {
		return "", fmt.Errorf("path %q is outside sandbox %s staging directory", sandboxPath, kind)
	}
	rel := strings.TrimPrefix(cleanTarget, prefix)
	if rel == ".." || strings.HasPrefix(rel, "../") {
		return "", fmt.Errorf("path %q escapes sandbox %s staging directory", sandboxPath, kind)
	}
	absBase, err := resolveRealPath(hostBase)
	if err != nil {
		return "", err
	}
	return filepath.Join(absBase, filepath.FromSlash(rel)), nil
}

func resolveRealPath(target string) (string, error) {
	abs, err := filepath.Abs(target)
	if err != nil {
		return "", err
	}
	if resolved, err := filepath.EvalSymlinks(abs); err == nil {
		return resolved, nil
	}
	var tail []string
	cur := abs
	for {
		parent := filepath.Dir(cur)
		if parent == cur {
			return abs, nil
		}
		tail = append(tail, filepath.Base(cur))
		cur = parent
		if resolved, err := filepath.EvalSymlinks(cur); err == nil {
			for i := len(tail) - 1; i >= 0; i-- {
				resolved = filepath.Join(resolved, tail[i])
			}
			return resolved, nil
		}
	}
}

// EnsureSandboxSessionSubdir creates a private subdirectory inside the sandbox
// session staging root and returns both its host and container POSIX paths.
func EnsureSandboxSessionSubdir(sb spi.SandboxExecutor, sub string) (hostDir, sandboxDir string, err error) {
	hostBase, sandboxBase, err := sb.ResolveStaging(spi.SandboxStagingSession)
	if err != nil {
		return "", "", err
	}
	hostDir = hostBase
	sandboxDir = path.Clean(sandboxBase)
	if sub != "" {
		hostDir = filepath.Join(hostBase, filepath.FromSlash(sub))
		sandboxDir = path.Join(sandboxDir, sub)
	}
	if err := os.MkdirAll(hostDir, 0o700); err != nil {
		return "", "", fmt.Errorf("create sandbox session subdir %q: %w", sub, err)
	}
	return hostDir, sandboxDir, nil
}

// SandboxSkillsPrompt renders the loaded skills section using in-sandbox paths
// when executing inside a SandboxExecutor.
func SandboxSkillsPrompt(req spi.OpenRequest) string {
	if req.Skills == nil {
		return ""
	}
	if req.Sandbox != nil {
		if _, sandboxDir, err := req.Sandbox.ResolveStaging(spi.SandboxStagingSkills); err == nil {
			return req.Skills.PromptSectionWithRoot(sandboxDir)
		}
	}
	return req.Skills.PromptSection()
}

// EnvSliceToSandboxMap converts KEY=VALUE entries into a map for sandbox exec.
func EnvSliceToSandboxMap(entries []string) map[string]string {
	out := make(map[string]string, len(entries))
	for _, entry := range entries {
		if key, val, ok := strings.Cut(entry, "="); ok && key != "" {
			out[key] = val
		}
	}
	return out
}

// AttachStderrTail drains a sandbox ManagedProcess stderr stream into a bounded
// StderrTail for upstream failure classification.
func AttachStderrTail(r io.ReadCloser) *StderrTail {
	tail := &StderrTail{}
	if r == nil {
		return tail
	}
	go func() {
		defer r.Close()
		_, _ = io.Copy(tail, r)
	}()
	return tail
}

// SetWriteDeadline applies a write deadline if w supports it (e.g. *os.File).
func SetWriteDeadline(w io.Writer, deadline time.Time) error {
	if dw, ok := w.(interface{ SetWriteDeadline(time.Time) error }); ok {
		return dw.SetWriteDeadline(deadline)
	}
	return nil
}

// NormalizeOpenAIGatewayURL appends "/v1" to a bare gateway origin (for example
// "http://gateway:3425" or "https://ai.example.com/") when wireAPI is
// MODEL_WIRE_API_UNSPECIFIED. Explicit paths (including "/v1" or a custom proxy
// prefix) and explicit wire APIs are preserved verbatim.
func NormalizeOpenAIGatewayURL(raw string, wireAPI pb.ModelWireAPI) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || wireAPI != pb.ModelWireAPI_MODEL_WIRE_API_UNSPECIFIED {
		return trimmed
	}
	u, err := url.Parse(trimmed)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return trimmed
	}
	if u.Path != "" && u.Path != "/" {
		return trimmed
	}
	u.Path = "/v1"
	return u.String()
}

// SetReadDeadline applies a read deadline if r supports it (e.g. *os.File).
func SetReadDeadline(r io.Reader, deadline time.Time) error {
	if dr, ok := r.(interface{ SetReadDeadline(time.Time) error }); ok {
		return dr.SetReadDeadline(deadline)
	}
	return nil
}
