//go:build unix

package main

import (
	"context"
	"errors"
	"io"
	"os"

	"golang.org/x/sys/unix"
)

func withConsoleInput(ctx context.Context, use func(io.Reader)) error {
	use(consoleInput{ctx.Done(), int32(os.Stdin.Fd())})
	return nil
}

type consoleInput struct {
	done <-chan struct{}
	fd   int32
}

// A blocking terminal read cannot be interrupted by closing os.Stdin on
// every Unix target. Wait for readiness with a bounded, cancellable poll.
func (r consoleInput) Read(buf []byte) (int, error) {
	fds := []unix.PollFd{{Fd: r.fd, Events: unix.POLLIN}}
	for {
		select {
		case <-r.done:
			return 0, context.Canceled
		default:
		}
		ready, err := unix.Poll(fds, 200)
		if errors.Is(err, unix.EINTR) || (err == nil && ready == 0) {
			continue
		}
		if err != nil {
			return 0, err
		}
		if fds[0].Revents&unix.POLLNVAL != 0 {
			return 0, os.ErrInvalid
		}
		return os.Stdin.Read(buf)
	}
}
