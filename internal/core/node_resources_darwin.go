//go:build darwin

package core

import "golang.org/x/sys/unix"

func hostMemoryBytes() (total, available int64) {
	if mem, err := unix.SysctlUint64("hw.memsize"); err == nil {
		total = int64(mem)
	}
	// Pure-Go CGO_ENABLED=0 fallback on macOS without calling Mach CGO APIs.
	return total, 0
}
