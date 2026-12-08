package procgroup

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"runtime"
)

// ExecutableSHA256 hashes a regular executable and checks that its path still
// resolves to the same file. Execution can retain the path used by launchers.
func ExecutableSHA256(path string) (string, error) {
	initial, err := os.Stat(path)
	if err != nil {
		return "", err
	}
	if err := checkExecutable(initial); err != nil {
		return "", err
	}
	file, err := openExecutable(path)
	if err != nil {
		return "", err
	}
	defer file.Close()
	before, err := file.Stat()
	if err != nil {
		return "", err
	}
	if err := checkExecutable(before); err != nil {
		return "", err
	}
	if !sameExecutable(initial, before) {
		return "", fmt.Errorf("executable changed before hashing")
	}
	hash := sha256.New()
	if _, err := io.Copy(hash, file); err != nil {
		return "", err
	}
	after, err := os.Stat(path)
	if err != nil {
		return "", err
	}
	if err := checkExecutable(after); err != nil {
		return "", err
	}
	if !sameExecutable(before, after) {
		return "", fmt.Errorf("executable changed while hashing")
	}
	return hex.EncodeToString(hash.Sum(nil)), nil
}

func checkExecutable(info os.FileInfo) error {
	if !info.Mode().IsRegular() {
		return fmt.Errorf("executable is not a regular file")
	}
	if runtime.GOOS != "windows" && info.Mode().Perm()&0o002 != 0 {
		return fmt.Errorf("executable is world-writable")
	}
	return nil
}

func sameExecutable(a, b os.FileInfo) bool {
	return os.SameFile(a, b) && a.Size() == b.Size() && a.ModTime().Equal(b.ModTime())
}

// PluginSocketTempDir returns a short fallback temp directory on Unix when
// os.TempDir() is long enough that nested go-plugin socket paths risk
// exceeding the 104-byte sockaddr_un.sun_path limit (notably on macOS).
func PluginSocketTempDir() string {
	if runtime.GOOS == "windows" || len(os.TempDir()) <= 60 {
		return ""
	}
	if info, err := os.Stat("/tmp"); err == nil && info.IsDir() {
		return "/tmp"
	}
	return ""
}
