//go:build !windows

package procgroup

import (
	"os"
	"os/exec"
	"testing"
	"time"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestTerminateReapedLeaderConfirmsCleanup(t *testing.T) {
	cmd := exec.Command(os.Args[0], "-test.run=^TestProcgroupHelperExit$")
	cmd.Env = append(os.Environ(), "AGENTD_PROCGROUP_HELPER=1")
	Configure(cmd)
	if err := cmd.Start(); err != nil {
		t.Fatalf("start helper: %v", err)
	}
	if err := cmd.Wait(); err != nil {
		t.Fatalf("wait helper: %v", err)
	}
	if got := Terminate(cmd, 200*time.Millisecond); got != agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED {
		t.Fatalf("expected CLEANUP_STATE_CONFIRMED after reaped leader, got %v", got)
	}
}

func TestProcgroupHelperExit(t *testing.T) {
	if os.Getenv("AGENTD_PROCGROUP_HELPER") != "1" {
		return
	}
	os.Exit(0)
}
