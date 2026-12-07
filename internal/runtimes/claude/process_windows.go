//go:build windows

package claude

import (
	"os/exec"
	"time"

	"agentd.dev/agentd/internal/procgroup"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func terminateClaudeGroup(cmd *exec.Cmd, grace time.Duration) pb.CleanupState {
	return procgroup.Terminate(cmd, grace)
}
