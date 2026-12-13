//go:build !windows

package hooks

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"strconv"
	"strings"
	"time"
)

func waitHookProcessExit(pid uint32, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		status, err := exec.Command("ps", "-o", "stat=", "-p", strconv.FormatUint(uint64(pid), 10)).Output()
		if err != nil {
			var exitErr *exec.ExitError
			if errors.As(err, &exitErr) && exitErr.ExitCode() == 1 {
				return nil
			}
			return err
		}
		// A zombie has exited even if the host has not yet reaped it.
		if strings.HasPrefix(strings.TrimSpace(string(status)), "Z") {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("process still active (%s): %w", strings.TrimSpace(string(status)), context.DeadlineExceeded)
		}
		time.Sleep(25 * time.Millisecond)
	}
}
