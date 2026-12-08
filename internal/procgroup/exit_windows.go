package procgroup

import (
	"fmt"
	"os/exec"

	"golang.org/x/sys/windows"
)

// ObserveExit waits on the original process handle without calling cmd.Wait.
func ObserveExit(cmd *exec.Cmd) error {
	var waitErr error
	err := cmd.Process.WithHandle(func(handle uintptr) {
		event, err := windows.WaitForSingleObject(windows.Handle(handle), windows.INFINITE)
		waitErr = err
		if err == nil && event != windows.WAIT_OBJECT_0 {
			waitErr = fmt.Errorf("unexpected process wait result %d", event)
		}
	})
	if err != nil {
		return err
	}
	return waitErr
}
