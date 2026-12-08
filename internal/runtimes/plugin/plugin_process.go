package plugin

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strconv"
	"sync"

	"agentd.dev/agentd/internal/procgroup"
	"github.com/hashicorp/go-plugin/runner"
)

// pluginProcess lets go-plugin own the handshake and transport while
// procgroup owns termination of the plugin and its descendants.
type pluginProcess struct {
	cmd            *exec.Cmd
	socketDir      string
	digest         string
	stdout, stderr io.ReadCloser

	mu         sync.Mutex
	id         string
	terminated bool
	wg         sync.WaitGroup
	waitErr    error
}

var _ runner.Runner = (*pluginProcess)(nil)

func (p *pluginProcess) Start(ctx context.Context) (err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	defer func() {
		if err != nil {
			_ = os.Remove(p.socketDir)
		}
	}()
	if p.terminated {
		return context.Canceled
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// Recheck the verified bytes at the point go-plugin launches the child.
	actual, err := procgroup.ExecutableSHA256(p.cmd.Path)
	if err != nil {
		return fmt.Errorf("recheck plugin executable: %w", err)
	}
	if actual != p.digest {
		return errors.New("plugin executable changed before start")
	}
	procgroup.Configure(p.cmd)
	if p.stdout, err = p.cmd.StdoutPipe(); err != nil {
		return err
	}
	if p.stderr, err = p.cmd.StderrPipe(); err != nil {
		_ = p.stdout.Close()
		return err
	}
	if err = p.cmd.Start(); err != nil {
		_ = p.stdout.Close()
		_ = p.stderr.Close()
		return err
	}
	if err = procgroup.Assign(p.cmd); err != nil {
		p.terminate()
		_ = p.cmd.Wait()
		return err
	}
	p.id = strconv.Itoa(p.cmd.Process.Pid)
	p.wg.Go(p.reap)
	return nil
}

func (p *pluginProcess) terminate() {
	if p.terminated {
		return
	}
	p.terminated = true
	if p.cmd.Process != nil {
		procgroup.Terminate(p.cmd, 0)
	}
}

func (p *pluginProcess) reap() {
	observed := procgroup.ObserveExit(p.cmd)
	p.mu.Lock()
	defer p.mu.Unlock()
	// Kill the remaining group before Wait frees the leader PID.
	p.terminate()
	p.waitErr = errors.Join(observed, p.cmd.Wait())
}

func (p *pluginProcess) Kill(context.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.terminate()
	return nil
}

func (p *pluginProcess) Wait(context.Context) error {
	p.wg.Wait()
	return p.waitErr
}

func (p *pluginProcess) ID() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.id
}

func (p *pluginProcess) Name() string                    { return p.cmd.Path }
func (p *pluginProcess) Stdout() io.ReadCloser           { return p.stdout }
func (p *pluginProcess) Stderr() io.ReadCloser           { return p.stderr }
func (p *pluginProcess) Diagnose(context.Context) string { return "" }

func (p *pluginProcess) PluginToHost(network, addr string) (string, string, error) {
	return network, addr, nil
}

func (p *pluginProcess) HostToPlugin(network, addr string) (string, string, error) {
	return network, addr, nil
}
