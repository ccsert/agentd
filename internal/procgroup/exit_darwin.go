package procgroup

import (
	"os/exec"

	"golang.org/x/sys/unix"
)

// ObserveExit waits for the leader to exit without reaping it.
func ObserveExit(cmd *exec.Cmd) error {
	queue, err := unix.Kqueue()
	if err != nil {
		return err
	}
	defer unix.Close(queue)
	change := []unix.Kevent_t{{
		Ident: uint64(cmd.Process.Pid), Filter: unix.EVFILT_PROC,
		Flags: unix.EV_ADD | unix.EV_ONESHOT, Fflags: unix.NOTE_EXIT,
	}}
	if _, err := unix.Kevent(queue, change, nil, nil); err != nil && err != unix.ESRCH {
		return err
	} else if err == unix.ESRCH {
		// The child may have already exited before registration.
		return nil
	}
	var events [1]unix.Kevent_t
	for {
		_, err := unix.Kevent(queue, nil, events[:], nil)
		if err != unix.EINTR {
			return err
		}
	}
}
