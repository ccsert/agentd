package gitworktree

import (
	"os"
	"syscall"
)

func syncLooseObject(f *os.File) error {
	// Match Git's default writeout-only mode on macOS. os.File.Sync
	// issues F_FULLFSYNC, including a device cache flush for every blob.
	for {
		err := syscall.Fsync(int(f.Fd()))
		if err != syscall.EINTR {
			return err
		}
	}
}
