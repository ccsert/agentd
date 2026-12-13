package cli

import (
	"os"
	"testing"

	"agentd.dev/agentd/internal/testkit"
)

func TestMain(m *testing.M) {
	if _, set := os.LookupEnv("AGENTD_LANG"); !set {
		if err := os.Setenv("AGENTD_LANG", "en"); err != nil {
			panic(err)
		}
	}
	_ = os.Unsetenv("CLICOLOR_FORCE")
	os.Exit(testkit.RunWithIsolatedKeyring(m))
}
