//go:build !darwin

package gitworktree

import "os"

func syncLooseObject(f *os.File) error {
	return f.Sync()
}
