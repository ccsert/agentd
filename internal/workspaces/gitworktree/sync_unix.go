//go:build !windows

package gitworktree

import (
	"errors"
	"os"
)

func syncDir(path string) error {
	f, err := os.Open(path)
	return syncOpenedDir(f, err)
}

func syncRootDir(root *os.Root, path string) error {
	f, err := root.Open(path)
	return syncOpenedDir(f, err)
}

func syncOpenedDir(f *os.File, err error) error {
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close())
}
