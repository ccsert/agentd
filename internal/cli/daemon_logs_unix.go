//go:build !windows

package cli

import "os"

func openLogForRead(path string) (*os.File, error) {
	return os.Open(path)
}
