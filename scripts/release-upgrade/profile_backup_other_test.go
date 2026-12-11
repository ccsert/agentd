//go:build !windows

package releaseupgrade

import "os"

func writeProfileBackupFile(_ string, dest string, data []byte) error {
	return os.WriteFile(dest, data, 0o600)
}
