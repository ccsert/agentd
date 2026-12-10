//go:build darwin || linux

package cli

import (
	"io"
	"os"

	"golang.org/x/sys/unix"
)

// enableChatTTYUTF8 sets IUTF8 on interactive canonical TTYs while agentd chat
// reads stdin so Backspace erases complete multi-byte UTF-8 characters (such as
// CJK glyphs or emoji) instead of leaving orphaned partial bytes in the buffer.
func enableChatTTYUTF8(in io.Reader) func() {
	file, ok := in.(*os.File)
	if !ok {
		return func() {}
	}
	raw, err := file.SyscallConn()
	if err != nil {
		return func() {}
	}
	var orig *unix.Termios
	var getErr error
	if err := raw.Control(func(fd uintptr) {
		orig, getErr = unix.IoctlGetTermios(int(fd), ttyGetTermios)
	}); err != nil || getErr != nil || orig == nil {
		return func() {}
	}
	if orig.Iflag&unix.IUTF8 != 0 {
		return func() {}
	}
	updated := *orig
	updated.Iflag |= unix.IUTF8
	var setErr error
	if err := raw.Control(func(fd uintptr) {
		setErr = unix.IoctlSetTermios(int(fd), ttySetTermios, &updated)
	}); err != nil || setErr != nil {
		return func() {}
	}
	return func() {
		if raw, err := file.SyscallConn(); err == nil {
			_ = raw.Control(func(fd uintptr) {
				_ = unix.IoctlSetTermios(int(fd), ttySetTermios, orig)
			})
		}
	}
}
