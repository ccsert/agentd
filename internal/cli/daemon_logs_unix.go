//go:build !windows

package cli

import "os"

func openLogForRead(path string) (*os.File, error) {
	return os.Open(path)
}

func renameActiveDaemonLog(from, to string) error {
	return os.Rename(from, to)
}
