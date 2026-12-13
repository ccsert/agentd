package transport_test

import (
	"os"
	"testing"

	"agentd.dev/agentd/internal/testkit"
)

func TestMain(m *testing.M) {
	os.Exit(testkit.RunWithIsolatedKeyring(m))
}
