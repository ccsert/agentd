package cli

import (
	"os"
	"testing"
)

func TestMain(m *testing.M) {
	if _, set := os.LookupEnv("AGENTD_LANG"); !set {
		if err := os.Setenv("AGENTD_LANG", "en"); err != nil {
			panic(err)
		}
	}
	_ = os.Unsetenv("CLICOLOR_FORCE")
	os.Exit(m.Run())
}
