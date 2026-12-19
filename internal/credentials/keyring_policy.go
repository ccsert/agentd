package credentials

import (
	"os"
	"os/user"
	"runtime"
	"strings"
)

// A temporary HOME is not a new macOS login session. The security helper
// would still reach the login keychain, even for profile-specific items.
func keyringDisabled() bool {
	if value := strings.TrimSpace(os.Getenv("AGENTD_DISABLE_KEYRING")); value == "1" || strings.EqualFold(value, "true") {
		return true
	}
	if runtime.GOOS != "darwin" {
		return false
	}
	account, err := user.Current()
	if err != nil {
		return true
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return true
	}
	if home == account.HomeDir {
		return false
	}
	actual, err := os.Stat(account.HomeDir)
	if err != nil {
		return true
	}
	effective, err := os.Stat(home)
	return err != nil || !os.SameFile(actual, effective)
}
