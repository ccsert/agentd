package vault

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"maps"
	"regexp"
	"slices"
	"strings"
	"time"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/credentials"
)

var (
	ErrSecretNotFound      = errors.New("vault secret not found")
	ErrUnauthorizedRuntime = errors.New("runtime is not authorized for vault secret")
	secretName             = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,63}$`)
	envName                = regexp.MustCompile(`^[A-Z][A-Z0-9_]{0,127}$`)
)

const saltKey = "vault:__salt__"

func ValidateName(name string) error {
	if !secretName.MatchString(name) {
		return errors.New("invalid vault secret name")
	}
	return nil
}

func DeriveEnvVar(name string) string {
	return strings.ToUpper(strings.ReplaceAll(name, "-", "_"))
}

func ValidateEnvVar(envVar string) error {
	if !envName.MatchString(envVar) {
		return errors.New("invalid vault environment variable name")
	}
	switch envVar {
	case "PATH", "HOME", "USER", "LOGNAME", "SHELL", "TERM", "TMPDIR", "TEMP", "TMP", "IFS", "ENV",
		"BASH_ENV", "PROMPT_COMMAND", "PS4", "GCONV_PATH", "HOSTALIASES", "LOCALDOMAIN", "RES_OPTIONS",
		"SYSTEMROOT", "COMSPEC", "PATHEXT", "WINDIR":
		return errors.New("reserved vault environment variable name")
	}
	for _, prefix := range []string{"DYLD_", "AGENTD_", "LD_"} {
		if strings.HasPrefix(envVar, prefix) {
			return errors.New("reserved vault environment variable prefix")
		}
	}
	return nil
}

func validateValue(value string) error {
	if value == "" || strings.ContainsRune(value, '\x00') {
		return errors.New("vault secret value must be nonempty and contain no NUL bytes")
	}
	return nil
}

func canonicalList(items []string) []string {
	var out []string
	for _, item := range items {
		if item = strings.TrimSpace(item); item != "" {
			out = append(out, item)
		}
	}
	slices.Sort(out)
	return slices.Compact(out)
}

func (v *profileVault) salt(create bool) (string, error) {
	salt, err := v.store.Get(saltKey)
	if errors.Is(err, credentials.ErrNotFound) && create && len(v.index.Secrets) == 0 {
		var raw [32]byte
		if _, err := rand.Read(raw[:]); err != nil {
			return "", err
		}
		salt = string(raw[:])
		err = v.store.Set(saltKey, salt)
	}
	if err != nil {
		return "", err
	}
	if len(salt) != 32 {
		return "", errors.New("invalid vault fingerprint salt")
	}
	return salt, nil
}

func hmacHex(salt, message string) string {
	sum := hmac.New(sha256.New, []byte(salt))
	sum.Write([]byte(message))
	return hex.EncodeToString(sum.Sum(nil))
}

func fingerprint(salt, name, value string) string {
	return "hmac:" + hmacHex(salt, name+"\x00"+value)[:12]
}

func credentialKey(name string) string { return "vault:" + name }

func Set(cfg config.Config, req SetRequest) (SecretSummary, error) {
	if err := ValidateName(req.Name); err != nil {
		return SecretSummary{}, err
	}
	if err := validateValue(req.Value); err != nil {
		return SecretSummary{}, err
	}
	if req.EnvVar == "" {
		req.EnvVar = DeriveEnvVar(req.Name)
	}
	if err := ValidateEnvVar(req.EnvVar); err != nil {
		return SecretSummary{}, err
	}
	v, closeVault, err := openVault(cfg)
	if err != nil {
		return SecretSummary{}, err
	}
	defer closeVault()
	return v.set(req)
}

func (v *profileVault) set(req SetRequest) (SecretSummary, error) {
	prev := v.index.Secrets[req.Name]
	meta := SecretMeta{
		Name: req.Name, Description: req.Description, EnvVar: req.EnvVar, Placeholder: FormatPlaceholder(req.Name),
		AllowedRuntimes: canonicalList(req.AllowedRuntimes), AllowedHosts: canonicalList(req.AllowedHosts),
		Tags: canonicalList(req.Tags), Version: prev.Version, CreatedAt: prev.CreatedAt,
	}
	return v.update(meta, req.Value)
}

func (v *profileVault) update(meta SecretMeta, value string) (SecretSummary, error) {
	salt, err := v.salt(true)
	if err != nil {
		return SecretSummary{}, err
	}
	meta.UpdatedAt = time.Now().UTC()
	if meta.CreatedAt.IsZero() {
		meta.CreatedAt = meta.UpdatedAt
	}
	meta.Version++
	meta.Fingerprint = fingerprint(salt, meta.Name, value)
	change := pendingChange{Name: meta.Name, Next: &meta}
	if err := writeJSON(v.pendingPath(), change); err != nil {
		return SecretSummary{}, err
	}
	if err := v.store.Set(credentialKey(meta.Name), value); err != nil {
		return SecretSummary{}, err
	}
	if err := v.commit(change); err != nil {
		return SecretSummary{}, err
	}
	return SecretSummary{SecretMeta: meta, IsSet: true}, nil
}

func Rotate(cfg config.Config, name, newValue string) (SecretSummary, error) {
	if err := ValidateName(name); err != nil {
		return SecretSummary{}, err
	}
	if err := validateValue(newValue); err != nil {
		return SecretSummary{}, err
	}
	v, closeVault, err := openVault(cfg)
	if err != nil {
		return SecretSummary{}, err
	}
	defer closeVault()
	meta, _, err := v.lookup(name)
	if err != nil || !meta.IsSet {
		if err == nil {
			err = ErrSecretNotFound
		}
		return SecretSummary{}, err
	}
	return v.update(meta.SecretMeta, newValue)
}

func (v *profileVault) lookup(name string) (SecretSummary, string, error) {
	meta, ok := v.index.Secrets[name]
	if !ok {
		return SecretSummary{}, "", ErrSecretNotFound
	}
	value, err := v.store.Get(credentialKey(name))
	if err != nil && !errors.Is(err, credentials.ErrNotFound) {
		return SecretSummary{}, "", err
	}
	return SecretSummary{SecretMeta: meta, IsSet: err == nil}, value, nil
}

func List(cfg config.Config, tagFilter string) ([]SecretSummary, error) {
	v, closeVault, err := openVault(cfg)
	if err != nil {
		return nil, err
	}
	defer closeVault()
	results := make([]SecretSummary, 0, len(v.index.Secrets))
	for _, name := range slices.Sorted(maps.Keys(v.index.Secrets)) {
		if tagFilter != "" && !slices.Contains(v.index.Secrets[name].Tags, tagFilter) {
			continue
		}
		meta, _, err := v.lookup(name)
		if err != nil {
			return nil, err
		}
		results = append(results, meta)
	}
	return results, nil
}

func GetMeta(cfg config.Config, name string) (SecretSummary, error) {
	meta, _, err := getSecret(cfg, name)
	return meta, err
}

func Reveal(cfg config.Config, name string) (SecretSummary, string, error) {
	meta, value, err := getSecret(cfg, name)
	if err == nil && !meta.IsSet {
		return SecretSummary{}, "", ErrSecretNotFound
	}
	return meta, value, err
}

func getSecret(cfg config.Config, name string) (SecretSummary, string, error) {
	if err := ValidateName(name); err != nil {
		return SecretSummary{}, "", err
	}
	v, closeVault, err := openVault(cfg)
	if err != nil {
		return SecretSummary{}, "", err
	}
	defer closeVault()
	return v.lookup(name)
}

func Delete(cfg config.Config, name string) error {
	if err := ValidateName(name); err != nil {
		return err
	}
	v, closeVault, err := openVault(cfg)
	if err != nil {
		return err
	}
	defer closeVault()
	if _, exists := v.index.Secrets[name]; !exists {
		return ErrSecretNotFound
	}
	change := pendingChange{Name: name}
	if err := writeJSON(v.pendingPath(), change); err != nil {
		return err
	}
	if err := v.store.Delete(credentialKey(name)); err != nil {
		return err
	}
	return v.commit(change)
}

func AuthorizeForRun(meta SecretMeta, runtimeID string) error {
	if len(meta.AllowedRuntimes) > 0 && !slices.Contains(meta.AllowedRuntimes, runtimeID) {
		return ErrUnauthorizedRuntime
	}
	return nil
}
