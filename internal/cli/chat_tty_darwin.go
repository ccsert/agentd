//go:build darwin

package cli

import "golang.org/x/sys/unix"

const (
	ttyGetTermios = unix.TIOCGETA
	ttySetTermios = unix.TIOCSETA
)
