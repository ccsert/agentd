package runtimes

import (
	"bufio"
	"context"
	"io"
	"os/exec"
	"sync"
	"time"

	"agentd.dev/agentd/internal/procgroup"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

// LineProcess owns an isolated process group and both pipes until Run returns.
type LineProcess struct {
	cmd *exec.Cmd
	in  io.WriteCloser
	out io.ReadCloser
}

func StartLineProcess(cmd *exec.Cmd) (*LineProcess, error) {
	procgroup.Configure(cmd)
	in, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		_ = in.Close()
		return nil, err
	}
	if err = cmd.Start(); err != nil {
		_ = in.Close()
		_ = out.Close()
		return nil, err
	}
	if err = procgroup.Assign(cmd); err != nil {
		procgroup.Terminate(cmd, 0)
		_ = cmd.Wait()
		procgroup.Release(cmd)
		return nil, err
	}

	return &LineProcess{cmd, in, out}, nil
}

// Run calls the protocol loop once and returns only after all workers stop.
// The loop must remain responsive to EOF, write failure and cancellation.
func (p *LineProcess) Run(maxFrame int, writes <-chan []byte, loop func(lines <-chan string, failed, exited <-chan struct{}) (bool, error)) (pb.CleanupState, bool, error) {
	cmd, in, out := p.cmd, p.in, p.out
	var workers sync.WaitGroup
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	lines := make(chan string)
	failed := make(chan struct{})
	exited := make(chan struct{})
	workers.Go(func() {
		defer close(lines)
		scanner := bufio.NewScanner(out)
		scanner.Buffer(make([]byte, 64<<10), maxFrame)
		for scanner.Scan() {
			select {
			case lines <- scanner.Text():
			case <-ctx.Done():
				return
			}
		}
	})
	workers.Go(func() {
		for {
			select {
			case frame := <-writes:
				if _, err := in.Write(frame); err != nil {
					close(failed)
					return
				}
			case <-ctx.Done():
				return
			}
		}
	})
	workers.Go(func() {
		if procgroup.ObserveExit(cmd) == nil {
			close(exited)
		}
	})
	force, err := loop(lines, failed, exited)
	cancel()
	grace := 300 * time.Millisecond
	if force || err != nil {
		grace = 0
	}
	cleanup := procgroup.TerminateOnExit(cmd, grace, exited)
	_ = in.Close()
	_ = out.Close()
	workers.Wait()
	_ = cmd.Wait()
	state := procgroup.ConfirmAfterWait(cmd, cleanup)
	procgroup.Release(cmd)
	return state, force, err
}
