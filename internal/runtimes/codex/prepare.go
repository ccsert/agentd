package codex

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"

	"agentd.dev/agentd/internal/runtimes"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

type preparedProcess struct {
	driver  *Driver
	session *session
	files   runtimes.LaunchFiles
	path    string
	env     []string
}

func (*Driver) SupportsProcessPreparation() bool { return true }

// Do not issue thread/start, select a model or load a project until admission.
func (d *Driver) PrepareProcess(ctx context.Context, scratch string) (spi.PreparedProcess, error) {
	path, err := exec.LookPath(d.executable)
	if err != nil {
		return nil, err
	}
	env, err := nativeHomeEnvironment()
	if err != nil {
		return nil, err
	}
	home := strings.TrimPrefix(env[0], "CODEX_HOME=")
	files, err := runtimes.WatchLaunchFiles(path, filepath.Join(home, "auth.json"), filepath.Join(home, "config.toml"))
	if err != nil {
		return nil, err
	}
	dir, err := runtimes.PreparationDir(scratch)
	if err != nil {
		return nil, err
	}
	req := spi.OpenRequest{Spec: &pb.RunSpec{ApprovalMode: "ask", UserQuestionsMode: "host"}, ResolvedWorkdir: dir}
	s, err := d.spawn(context.WithoutCancel(ctx), path, req, env, dir)
	if err != nil {
		_ = os.RemoveAll(dir)
		return nil, err
	}
	if err := s.initialize(ctx); err != nil {
		s.Close(context.Background(), true)
		return nil, err
	}
	return &preparedProcess{driver: d, session: s, files: files, path: path, env: env}, nil
}

func (p *preparedProcess) Discard() { p.session.Close(context.Background(), true) }

func (p *preparedProcess) OpenSession(ctx context.Context, req spi.OpenRequest) (spi.RuntimeSession, error) {
	if runtimes.HasLaunchConfig(req.ResolvedWorkdir, ".env", ".codex") || !p.files.Unchanged() {
		return nil, spi.ErrWarmUnavailable
	}
	return p.driver.openSession(ctx, req, p)
}

func (p *preparedProcess) bind(req spi.OpenRequest, path string, env []string) error {
	spec := req.Spec
	if path != p.path || !slices.Equal(env, p.env) || spi.EffectiveUserQuestionsMode(spec) != "host" {
		return spi.ErrWarmUnavailable
	}
	s := p.session
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped() || s.eventsClosed || s.nativeID != "" || s.busyLocked() || len(s.interactions) != 0 || s.runID != "" {
		return spi.ErrWarmUnavailable
	}
	s.runID, s.sessionID, s.host = spec.RunId, spec.SessionId, req.Host
	s.approvalMode, s.modelID = spec.ApprovalMode, spec.Model
	s.serviceTier, s.effort = spec.ServiceTier, spec.ReasoningEffort
	s.diagnostics = runtimes.NewDiagnosticScrubber(spec)
	return nil
}
