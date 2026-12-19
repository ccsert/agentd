package credentials

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"

	"github.com/zalando/go-keyring"
)

var errInvalidKey = errors.New("invalid credential key")

const keyringServicePrefix = "dev.agentd.profile."

// Store persists profile-scoped credentials. Vault secrets and plugin secret
// options use authenticated encryption. Ordinary tokens use the OS keyring or
// a private file when the keyring is unavailable.
type Store struct {
	service        string
	legacyService  string
	fallbackDir    string
	backend        atomic.Value
	disableKeyring bool
}

func NewStore(profile, profileDataDir string) *Store {
	return newStore(profile, profileDataDir, keyringDisabled())
}

func newStore(profile, profileDataDir string, disableKeyring bool) *Store {
	s := &Store{fallbackDir: filepath.Join(profileDataDir, "credentials"), disableKeyring: disableKeyring}
	dir, err := filepath.Abs(profileDataDir)
	if err != nil {
		return s
	}
	sum := sha256.Sum256([]byte(dir))
	legacy := keyringServicePrefix + profile
	s.service = fmt.Sprintf("%s:%x", legacy, sum[:6])
	s.fallbackDir = filepath.Join(dir, "credentials")
	if home, err := os.UserHomeDir(); err == nil {
		if standard, err := filepath.Abs(filepath.Join(home, ".agentd", "profiles", profile)); err == nil && dir == standard {
			s.legacyService = legacy
		}
	}
	return s
}

func (s *Store) Set(key, secret string) error {
	if vaultSecretKey.MatchString(key) {
		return s.setEncrypted(key, s.vaultSecretPath(key), secret)
	}
	if pluginOptionKey.MatchString(key) {
		return s.setEncrypted(key, s.pluginOptionPath(key), secret)
	}
	if !validKey(key) {
		return errInvalidKey
	}
	if !s.disableKeyring && s.service != "" {
		if err := keyring.Set(s.service, key, secret); err == nil {
			return nil
		}
	}
	return writePrivateCredential(s.fallbackPath(key), secret)
}

func (s *Store) Get(key string) (string, error) {
	if vaultSecretKey.MatchString(key) {
		return s.getEncrypted(key, s.vaultSecretPath(key))
	}
	if pluginOptionKey.MatchString(key) {
		return s.getEncrypted(key, s.pluginOptionPath(key))
	}
	if !validKey(key) {
		return "", errInvalidKey
	}
	var keyringErr error
	if !s.disableKeyring && s.service != "" {
		val, err := keyring.Get(s.service, key)
		if err == nil {
			return val, nil
		}
		keyringErr = err
	}
	raw, err := os.ReadFile(s.fallbackPath(key))
	if errors.Is(err, os.ErrNotExist) {
		if !s.disableKeyring && s.legacyService != "" && errors.Is(keyringErr, keyring.ErrNotFound) {
			if val, err := keyring.Get(s.legacyService, key); err == nil {
				return val, nil
			}
		}
		return "", ErrNotFound
	}
	if err != nil {
		return "", fmt.Errorf("read credential fallback: %w", err)
	}
	return strings.TrimSpace(string(raw)), nil
}

func (s *Store) Delete(key string) error {
	if vaultSecretKey.MatchString(key) {
		return removeCredential(s.vaultSecretPath(key))
	}
	if pluginOptionKey.MatchString(key) {
		return removeCredential(s.pluginOptionPath(key))
	}
	if !validKey(key) {
		return errInvalidKey
	}
	if !s.disableKeyring && s.service != "" {
		_ = keyring.Delete(s.service, key)
	}
	if !s.disableKeyring && s.legacyService != "" {
		_ = keyring.Delete(s.legacyService, key)
	}
	return removeCredential(s.fallbackPath(key))
}

func removeCredential(path string) error {
	err := os.Remove(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

func (s *Store) fallbackPath(key string) string {
	return filepath.Join(s.fallbackDir, key+".secret")
}

func validKey(key string) bool {
	return !strings.EqualFold(key, keyringDEK) && strings.TrimSpace(key) != "" &&
		!strings.Contains(key, "..") && !strings.ContainsAny(key, "/\\:\x00")
}

// ErrNotFound indicates no credential is stored for the given key.
var ErrNotFound = errors.New("credential not found")

func readPrivateCredential(path string) (string, error) {
	var value []byte
	var err error
	if runtime.GOOS == "windows" {
		// Root.ReadFile shares delete access with a concurrent replacement.
		var root *os.Root
		root, err = os.OpenRoot(filepath.Dir(path))
		if err == nil {
			defer root.Close()
			value, err = root.ReadFile(filepath.Base(path))
		}
	} else {
		value, err = os.ReadFile(path)
	}
	if errors.Is(err, os.ErrNotExist) {
		return "", ErrNotFound
	}
	return string(value), err
}

func writePrivateCredential(path, value string) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".secret-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	defer f.Close()
	if _, err := f.WriteString(value); err != nil {
		return err
	}
	if err := f.Chmod(0o600); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if runtime.GOOS == "windows" {
		// Root.Rename can replace a file while a reader holds it open on NTFS.
		root, err := os.OpenRoot(dir)
		if err != nil {
			return err
		}
		defer root.Close()
		return root.Rename(filepath.Base(f.Name()), filepath.Base(path))
	}
	return os.Rename(f.Name(), path)
}
