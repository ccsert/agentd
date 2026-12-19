package acp

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"

	"agentd.dev/agentd/internal/runtimes"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

type preparedProcess struct {
	driver  *Driver
	session *acpSession
	init    handshake
	files   runtimes.LaunchFiles
	path    string
}

// DSH resolves tools and instructions from session/new.cwd. Other ACP
// implementations can bind history to the process directory at startup.
func (d *Driver) SupportsProcessPreparation() bool {
	// DSH migrates settings.yaml on process boot. Merely selecting an Agent
	// must never rename the user's settings or edit their active profile.
	home, ok := resolveDSHHome()
	if !d.isDSHPreset() || !ok {
		return false
	}
	if !runtimes.HasLaunchConfig(home, legacyFile) {
		return true
	}
	info, err := os.Lstat(filepath.Join(home, legacyFile))
	return d.dshProfile() && err == nil && info.Mode().IsRegular() && info.Size() > 0 && info.Size() <= maxLegacyBytes
}

func (d *Driver) PrepareProcess(ctx context.Context, scratch string) (spi.PreparedProcess, error) {
	home, ok := resolveDSHHome()
	if !d.SupportsProcessPreparation() || !ok {
		return nil, spi.ErrWarmUnavailable
	}
	path, err := exec.LookPath(d.spec.Executable)
	if err != nil {
		return nil, err
	}
	profile := filepath.Join(home, "profiles", "acp")
	files, err := runtimes.WatchLaunchFiles(path, filepath.Join(home, "settings.yaml"),
		filepath.Join(home, ".env"), filepath.Join(home, ".credentials.yaml"), filepath.Join(home, "cordis.patch.yml"),
		filepath.Join(profile, "cordis.patch.yml"), filepath.Join(profile, "package.json"))
	if err != nil {
		return nil, err
	}
	dir, err := runtimes.PreparationDir(scratch)
	if err != nil {
		return nil, err
	}
	args := d.spec.Args
	if d.dshProfile() {
		args, err = d.dshArgs(ctx, path, dir, dshPrepare)
		if err != nil {
			_ = os.RemoveAll(dir)
			return nil, err
		}
	}
	if ctx.Err() != nil || !files.Unchanged() || !d.SupportsProcessPreparation() {
		_ = os.RemoveAll(dir)
		return nil, spi.ErrWarmUnavailable
	}
	cmd := exec.CommandContext(context.WithoutCancel(ctx), path, args...)
	cmd.Dir = dir
	cmd.Env = d.filterEnvironment(cmd.Environ())
	sess, runCtx, err := startSession(cmd, "", true, dir, &pb.RunSpec{ApprovalMode: "ask"})
	if err != nil {
		_ = os.RemoveAll(dir)
		return nil, err
	}
	init, err := sess.conn.Initialize(ctx, "0.2.0", d.clientCapabilities("", true))
	if err != nil {
		sess.Close(context.Background(), true)
		return nil, err
	}
	// The worker sleeps on wake. Only the regular open path can enqueue a prompt.
	sess.mu.Lock()
	if sess.closing {
		sess.mu.Unlock()
		sess.Close(context.Background(), true)
		return nil, spi.ErrWarmUnavailable
	}
	sess.lifecycle.Add(1)
	go sess.runPrompts(runCtx)
	sess.mu.Unlock()
	return &preparedProcess{driver: d, session: sess, init: init, files: files, path: path}, nil
}

func (p *preparedProcess) Discard() { p.session.Close(context.Background(), true) }

func (p *preparedProcess) OpenSession(ctx context.Context, req spi.OpenRequest) (spi.RuntimeSession, error) {
	// DSH reads a project .env at process launch, before session/new.
	if runtimes.HasLaunchConfig(req.ResolvedWorkdir, ".env") || !p.files.Unchanged() {
		return nil, spi.ErrWarmUnavailable
	}
	return p.driver.openSession(ctx, req, p)
}

func (p *preparedProcess) bind(spec *pb.RunSpec) error {
	s := p.session
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing || disconnected(s.conn.Done()) || s.nativeID != "" || len(s.interactions) != 0 || s.caps != nil {
		return spi.ErrWarmUnavailable
	}
	s.approvalMode = spec.GetApprovalMode()
	s.diagnostics = runtimes.NewDiagnosticScrubber(spec)
	s.modelID = spec.GetModel()
	return nil
}
