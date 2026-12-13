package docker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os/exec"
	"sync"
	"time"

	"agentd.dev/agentd/internal/procgroup"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

func (p *Provider) command(ctx context.Context, env []string, args ...string) (string, string, error) {
	if len(p.dockerPrefixArgs) != 0 {
		args = append(append([]string(nil), p.dockerPrefixArgs...), args...)
	}
	cmd := exec.CommandContext(ctx, p.dockerBin, args...)
	cmd.Env = env
	return runCommand(ctx, cmd)
}

func runCommand(ctx context.Context, cmd *exec.Cmd) (string, string, error) {
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	procgroup.Configure(cmd)
	cmd.WaitDelay = time.Second

	// Wait for process-group setup before handling a concurrent cancellation.
	assigned := make(chan struct{})
	var cleanupOnce sync.Once
	var cleanupState agentdv1.CleanupState
	cleanup := func() {
		cleanupOnce.Do(func() { cleanupState = procgroup.Terminate(cmd, 0) })
	}
	cmd.Cancel = func() error {
		<-assigned
		cleanup()
		return nil
	}
	if err := cmd.Start(); err != nil {
		return "", "", err
	}
	assignErr := procgroup.Assign(cmd)
	close(assigned)
	if assignErr != nil {
		cleanup()
	}
	err := cmd.Wait()
	cleanup()
	if ctx.Err() != nil {
		err = ctx.Err()
	}
	if assignErr != nil {
		err = errors.Join(err, assignErr)
	}
	cleanupState = procgroup.ConfirmAfterWait(cmd, cleanupState)
	if cleanupState != agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED {
		return "", "", errors.Join(err, fmt.Errorf("subprocess cleanup state: %s", cleanupState))
	}
	// Keep the CLI output out of errors. It can contain a credentialed Git
	// URL or Docker environment data echoed by a daemon or helper.
	return stdout.String(), stderr.String(), err
}
