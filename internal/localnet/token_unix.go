//go:build !windows

package localnet

import (
	"errors"
	"os"

	"golang.org/x/sys/unix"
)

func createTokenFile(dir string) (*os.File, error) {
	return os.CreateTemp(dir, ".daemon-token-*")
}

func openTokenFile(path string) (*os.File, error) {
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), path), nil
}

func checkTokenAccess(_ *os.File, info os.FileInfo) error {
	if info.Mode().Perm()&0o077 != 0 {
		return errors.New("local token file permissions allow access by another user")
	}
	return nil
}
