package procgroup

import (
	"os/exec"

	"golang.org/x/sys/unix"
)

// ObserveExit waits for the leader to exit while leaving its PID reserved.
// The caller still owns cmd.Wait and must call it exactly once afterward.
func ObserveExit(cmd *exec.Cmd) error {
	for {
		var info unix.Siginfo
		err := unix.Waitid(unix.P_PID, cmd.Process.Pid, &info, unix.WEXITED|unix.WNOWAIT, nil)
		if err != unix.EINTR {
			return err
		}
	}
}
