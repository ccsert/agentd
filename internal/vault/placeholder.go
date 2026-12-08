package vault

import (
	"errors"
	"maps"
	"regexp"
	"slices"
	"strings"

	"agentd.dev/agentd/internal/config"
)

const (
	PlaceholderPrefix = "{{agentd:secret:"
	PlaceholderSuffix = "}}"
)

var (
	secretReference = regexp.MustCompile(regexp.QuoteMeta(PlaceholderPrefix) + `([a-z][a-z0-9_-]{0,63})` + regexp.QuoteMeta(PlaceholderSuffix))
	rawSecret       = regexp.MustCompile(`-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z0-9 ]*PRIVATE KEY-----` +
		`|(?i:\bBearer\s+)([A-Za-z0-9\-._~+/]+=*)` +
		`|\bsk-[A-Za-z0-9_-]{16,}|\bgh[pousr]_[A-Za-z0-9]{20,}` +
		`|\beyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}`)
)

func FormatPlaceholder(name string) string {
	return PlaceholderPrefix + name + PlaceholderSuffix
}

func ExtractReferences(text string) []string {
	names := make(map[string]struct{})
	for _, match := range secretReference.FindAllStringSubmatch(text, -1) {
		names[match[1]] = struct{}{}
	}
	return slices.Sorted(maps.Keys(names))
}

type knownValue struct {
	value string
	alias string
}

func (v *profileVault) knownValues() ([]knownValue, error) {
	var known []knownValue
	for name := range v.index.Secrets {
		meta, value, err := v.lookup(name)
		if err != nil {
			return nil, err
		}
		if meta.IsSet && len(value) >= 6 {
			known = append(known, knownValue{value: value, alias: name})
		}
	}
	slices.SortFunc(known, func(a, b knownValue) int {
		if len(a.value) != len(b.value) {
			return len(b.value) - len(a.value)
		}
		return strings.Compare(a.alias, b.alias)
	})
	return known, nil
}

type textPart struct {
	text        string
	placeholder bool
}

func preserveReferences(text string) []textPart {
	var parts []textPart
	start := 0
	for _, match := range secretReference.FindAllStringIndex(text, -1) {
		parts = append(parts, textPart{text: text[start:match[0]]}, textPart{text: text[match[0]:match[1]], placeholder: true})
		start = match[1]
	}
	return append(parts, textPart{text: text[start:]})
}

func replaceKnown(parts []textPart, known knownValue) []textPart {
	var replaced []textPart
	for i, part := range parts {
		if part.placeholder || !strings.Contains(part.text, known.value) {
			if replaced != nil {
				replaced = append(replaced, part)
			}
			continue
		}
		if replaced == nil {
			replaced = append(make([]textPart, 0, len(parts)+2), parts[:i]...)
		}
		first := true
		for plain := range strings.SplitSeq(part.text, known.value) {
			if !first {
				replaced = append(replaced, textPart{text: FormatPlaceholder(known.alias), placeholder: true})
			}
			replaced = append(replaced, textPart{text: plain})
			first = false
		}
	}
	if replaced == nil {
		return parts
	}
	return replaced
}

func TokenizeText(cfg config.Config, text string, autoStore bool) (tokenized string, refs []string, autoStored []string, err error) {
	v, closeVault, err := openVault(cfg)
	if err != nil {
		return "", nil, nil, err
	}
	defer closeVault()
	known, err := v.knownValues()
	if err != nil {
		return "", nil, nil, err
	}
	parts := preserveReferences(text)
	for _, value := range known {
		parts = replaceKnown(parts, value)
	}
	var out strings.Builder
	for _, part := range parts {
		if !autoStore || part.placeholder {
			out.WriteString(part.text)
			continue
		}
		if err := v.tokenizeRaw(&out, part.text, &autoStored); err != nil {
			slices.Sort(autoStored)
			return "", nil, autoStored, err
		}
	}
	tokenized = out.String()
	slices.Sort(autoStored)
	return tokenized, ExtractReferences(tokenized), autoStored, nil
}

func (v *profileVault) tokenizeRaw(out *strings.Builder, text string, autoStored *[]string) error {
	start := 0
	for _, match := range rawSecret.FindAllStringSubmatchIndex(text, -1) {
		from, to := match[0], match[1]
		if match[2] >= 0 {
			from = match[2]
			if to-from < 16 {
				continue
			}
		}
		alias, stored, err := v.autoStore(text[from:to])
		if err != nil {
			return err
		}
		if stored {
			*autoStored = append(*autoStored, alias)
		}
		out.WriteString(text[start:from])
		out.WriteString(FormatPlaceholder(alias))
		start = to
	}
	out.WriteString(text[start:])
	return nil
}

func (v *profileVault) autoStore(value string) (string, bool, error) {
	if err := validateValue(value); err != nil {
		return "", false, err
	}
	salt, err := v.salt(true)
	if err != nil {
		return "", false, err
	}
	alias := "auto_" + hmacHex(salt, value)[:10]
	meta, existing, err := v.lookup(alias)
	switch {
	case errors.Is(err, ErrSecretNotFound):
		_, err := v.set(SetRequest{Name: alias, Value: value, EnvVar: "VAULT_" + strings.ToUpper(alias), Tags: []string{"auto-detected"}})
		return alias, err == nil, err
	case err != nil:
		return "", false, err
	case !meta.IsSet || existing != value:
		return "", false, errors.New("vault auto-detected alias collision")
	default:
		return alias, false, nil
	}
}

func RevealText(cfg config.Config, text string) (revealed string, count int, err error) {
	refs := ExtractReferences(text)
	if len(refs) == 0 {
		return text, 0, nil
	}
	v, closeVault, err := openVault(cfg)
	if err != nil {
		return "", 0, err
	}
	defer closeVault()
	values := make(map[string]string, len(refs))
	for _, alias := range refs {
		meta, value, err := v.lookup(alias)
		if err != nil && !errors.Is(err, ErrSecretNotFound) {
			return "", 0, err
		}
		if meta.IsSet {
			values[meta.Placeholder] = value
		}
	}
	revealed = secretReference.ReplaceAllStringFunc(text, func(placeholder string) string {
		if value, ok := values[placeholder]; ok {
			count++
			return value
		}
		return placeholder
	})
	return revealed, count, nil
}
