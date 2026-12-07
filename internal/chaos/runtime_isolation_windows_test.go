package chaos_test

import (
	"errors"
	"fmt"
	"testing"

	"golang.org/x/sys/windows"
)

func chaosProcessAlive(pid int) (bool, error) {
	handle, err := windows.OpenProcess(windows.SYNCHRONIZE, false, uint32(pid))
	if errors.Is(err, windows.ERROR_INVALID_PARAMETER) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer windows.CloseHandle(handle)
	switch status, err := windows.WaitForSingleObject(handle, 0); {
	case err != nil:
		return false, err
	case status == uint32(windows.WAIT_TIMEOUT):
		return true, nil
	case status == windows.WAIT_OBJECT_0:
		return false, nil
	default:
		return false, fmt.Errorf("unexpected wait status: %d", status)
	}
}

func chaosProfileTempDir(t *testing.T) string { return t.TempDir() }

func chaosSymlinkUnavailable(err error) bool {
	return errors.Is(err, windows.ERROR_PRIVILEGE_NOT_HELD)
}
