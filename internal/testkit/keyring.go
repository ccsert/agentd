// Package testkit contains helpers for isolated test processes only.
package testkit

import (
	"errors"
	"os"
	"testing"

	"github.com/zalando/go-keyring"
)

// RunWithIsolatedKeyring installs a process-local provider before any test
// can create a profile. Changing HOME alone does not isolate macOS Keychain.
// Tests exercising the in-memory provider or explicit master keys may set
// them after this point. Never inherit a developer's real master key.
func RunWithIsolatedKeyring(m *testing.M) int {
	if err := os.Unsetenv("AGENTD_MASTER_KEY"); err != nil {
		panic(err)
	}
	keyring.MockInitWithError(errors.New("test keyring unavailable"))
	return m.Run()
}
