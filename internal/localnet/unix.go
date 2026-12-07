//go:build !windows

package localnet

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

func listenUnix(path string) (net.Listener, error) {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	// Serialize stale detection and binding across daemon processes without
	// leaving another file in the profile directory.
	lock, err := os.Open(dir)
	if err != nil {
		return nil, err
	}
	defer lock.Close()
	for {
		err = unix.Flock(int(lock.Fd()), unix.LOCK_EX)
		if !errors.Is(err, syscall.EINTR) {
			break
		}
	}
	if err != nil {
		return nil, fmt.Errorf("lock unix socket directory: %w", err)
	}

	if err := removeStaleSocket(path); err != nil {
		return nil, err
	}
	ln, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(path, 0o600); err != nil {
		_ = ln.Close()
		return nil, err
	}
	info, err := os.Lstat(path)
	if err != nil {
		_ = ln.Close()
		return nil, err
	}
	ln.SetUnlinkOnClose(false)
	return &unixListener{UnixListener: ln, path: path, info: info}, nil
}

func removeStaleSocket(path string) error {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSocket == 0 {
		return fmt.Errorf("unix socket path %q is occupied by a non-socket file", path)
	}
	conn, err := net.DialTimeout("unix", path, 200*time.Millisecond)
	if err == nil {
		_ = conn.Close()
		return fmt.Errorf("socket already in use: %s", path)
	}
	if errors.Is(err, os.ErrNotExist) {
		return nil // The previous listener closed and removed its socket.
	}
	// Timeouts (including a full accept queue) and permission errors may
	// indicate a live listener.
	if !errors.Is(err, syscall.ECONNREFUSED) {
		return fmt.Errorf("probe existing unix socket: %w", err)
	}
	return removeSocket(path, info)
}

func dialUnix(ctx context.Context, path string) (net.Conn, error) {
	return (&net.Dialer{}).DialContext(ctx, "unix", path)
}

type unixListener struct {
	*net.UnixListener
	path string
	info os.FileInfo
	once sync.Once
}

func (ln *unixListener) Close() error {
	var err error = net.ErrClosed
	ln.once.Do(func() {
		// Unlink while the socket is still listening, so a competing Listen
		// cannot mistake this inode for a stale socket.
		err = errors.Join(removeSocket(ln.path, ln.info), ln.UnixListener.Close())
	})
	return err
}

func removeSocket(path string, info os.FileInfo) error {
	current, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !os.SameFile(info, current) {
		return fmt.Errorf("unix socket path %q changed", path)
	}
	return os.Remove(path)
}
