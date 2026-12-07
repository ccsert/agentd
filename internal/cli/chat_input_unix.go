//go:build unix

package cli

import (
	"context"
	"errors"
	"os"

	"golang.org/x/sys/unix"
)

func readChatFile(done <-chan struct{}, file *os.File, p []byte) (int, error) {
	raw, err := file.SyscallConn()
	if err != nil {
		return 0, err
	}
	// Inherited terminal and pipe descriptors may have no Go read deadline.
	// Poll readiness without changing the caller's descriptor flags.
	var descriptors [1]unix.PollFd
	for {
		select {
		case <-done:
			return 0, context.Canceled
		default:
		}
		var ready int
		var pollErr error
		err := raw.Control(func(fd uintptr) {
			descriptors[0] = unix.PollFd{Fd: int32(fd), Events: unix.POLLIN}
			ready, pollErr = unix.Poll(descriptors[:], 100)
		})
		if err != nil {
			return 0, err
		}
		if pollErr != nil && !errors.Is(pollErr, unix.EINTR) {
			return 0, pollErr
		}
		if ready > 0 {
			return file.Read(p)
		}
	}
}
