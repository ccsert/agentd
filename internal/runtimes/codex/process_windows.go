//go:build windows

package codex

import (
	"os/exec"
	"time"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

func confirmGroupCleanup(_ *exec.Cmd, state agentdv1.CleanupState, _ time.Duration) agentdv1.CleanupState {
	return state
}
