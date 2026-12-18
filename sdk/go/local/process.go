package local

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"

	"agentd.dev/agentd/internal/procgroup"
)

type child struct {
	cmd       *exec.Cmd
	done      chan struct{}
	stderr    diagnosticTail
	exit      error
	once      sync.Once
	signalErr error
}

// cmd.Wait joins the stderr copier before done is closed.
type diagnosticTail []byte

func (t *diagnosticTail) Write(p []byte) (int, error) {
	const size = 4096
	if len(p) >= size {
		*t = append((*t)[:0], p[len(p)-size:]...)
	} else {
		keep := min(len(*t), size-len(p))
		*t = append((*t)[:0], (*t)[len(*t)-keep:]...)
		*t = append(*t, p...)
	}
	return len(p), nil
}

func launch(opts Options) (*child, error) {
	cmd := exec.Command(opts.Executable, "daemon", "run", "--profile", opts.Profile, "--local", "--local-auth", "--listen", "auto", "--workspace-grants", "--wait-for-lock", "10s")
	procgroup.Configure(cmd)
	p := &child{cmd: cmd, done: make(chan struct{})}
	cmd.Stderr = &p.stderr
	cmd.WaitDelay = time.Second
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	if err := procgroup.Assign(cmd); err != nil {
		procgroup.Terminate(cmd, time.Second)
		_ = cmd.Wait()
		return nil, err
	}
	go func() {
		defer close(p.done)
		defer procgroup.Release(cmd)
		p.exit = cmd.Wait()
	}()
	return p, nil
}

func (p *child) startError() error {
	if p.exit == nil {
		return errors.New("agentd exited before readiness")
	}
	return fmt.Errorf("agentd exited before readiness (%w): %s", p.exit, strings.TrimSpace(string(p.stderr)))
}

func (p *child) stop(ctx context.Context) error {
	select {
	case <-p.done:
		return p.exit
	default:
	}
	p.once.Do(func() { p.signalErr = interrupt(p.cmd.Process) })
	if p.signalErr != nil && !errors.Is(p.signalErr, os.ErrProcessDone) {
		return p.signalErr
	}
	select {
	case <-p.done:
		return p.exit
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Only an unreturned startup attempt may be force-stopped. The process
// handle is owned by this host, even if another daemon won the socket.
func (p *child) abandon() {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := p.stop(ctx); err != nil {
		_ = p.cmd.Process.Kill()
		<-p.done
	}
}
