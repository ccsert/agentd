// Package filelock serializes operations on a shared local directory.
package filelock

import (
	"os"
	"path/filepath"
)

// Acquire locks path until the returned release function is called.
// The OS also releases the lock when the process exits.
func Acquire(path string) (release func(), err error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := lockFile(f); err != nil {
		_ = f.Close()
		return nil, err
	}
	return func() { _ = f.Close() }, nil
}
