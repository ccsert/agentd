package cli

import (
	"fmt"
	"os"
	"strings"
)

type language string

const (
	english language = "en"
	chinese language = "zh"
)

func (l language) text(en, zh string) string {
	if l == chinese {
		return zh
	}
	return en
}

func resolveLanguage(mode string, explicit bool, getenv func(string) string) language {
	if !explicit {
		mode = getenv("AGENTD_LANG")
	}
	mode = strings.ToLower(strings.TrimSpace(mode))
	switch {
	case mode == "en":
		return english
	case strings.HasPrefix(mode, "zh"):
		return chinese
	}
	for _, name := range []string{"LC_ALL", "LC_MESSAGES", "LANG"} {
		value := strings.ToLower(strings.TrimSpace(getenv(name)))
		if value != "" {
			if strings.HasPrefix(value, "zh") {
				return chinese
			}
			break
		}
	}
	return english
}

func (f *globalFlags) language() language {
	return resolveLanguage(f.lang, f.langSet, os.Getenv)
}

// choiceFlag validates presentation options during Cobra's flag parsing, including
// when the invocation asks for help.
type choiceFlag struct {
	value *string
	set   *bool
	valid []string
}

func (v choiceFlag) String() string { return *v.value }
func (v choiceFlag) Type() string   { return "string" }
func (v choiceFlag) Set(value string) error {
	for _, valid := range v.valid {
		if value == valid {
			*v.value, *v.set = value, true
			return nil
		}
	}
	return fmt.Errorf("expected %s", strings.Join(v.valid, ", "))
}
