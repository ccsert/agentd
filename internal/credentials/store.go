package credentials

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/zalando/go-keyring"
)

var errInvalidKey = errors.New("invalid credential key")

const keyringServicePrefix = "dev.agentd.profile."

// Store persists profile-scoped control-plane credentials using the OS keyring
// (macOS Keychain / Windows Credential Manager / Linux Secret Service) and
// transparently falls back to 0600 local files in headless environments.
type Store struct {
	profile     string
	fallbackDir string
}

func NewStore(profile, profileDataDir string) *Store {
	return &Store{
		profile:     profile,
		fallbackDir: filepath.Join(profileDataDir, "credentials"),
	}
}

func (s *Store) Set(key, secret string) error {
	if vaultSecretKey.MatchString(key) {
		return s.setVaultSecret(key, secret)
	}
	if pluginOptionKey.MatchString(key) {
		return s.setPluginOption(key, secret)
	}
	if !validKey(key) {
		return errInvalidKey
	}
	service := keyringServicePrefix + s.profile
	if err := keyring.Set(service, key, secret); err == nil {
		return nil
	}
	if err := os.MkdirAll(s.fallbackDir, 0o700); err != nil {
		return fmt.Errorf("create credential fallback dir: %w", err)
	}
	return os.WriteFile(s.fallbackPath(key), []byte(secret), 0o600)
}

func (s *Store) Get(key string) (string, error) {
	if vaultSecretKey.MatchString(key) {
		return s.getVaultSecret(key)
	}
	if pluginOptionKey.MatchString(key) {
		return s.getPluginOption(key)
	}
	if !validKey(key) {
		return "", errInvalidKey
	}
	service := keyringServicePrefix + s.profile
	if val, err := keyring.Get(service, key); err == nil {
		return val, nil
	}
	raw, err := os.ReadFile(s.fallbackPath(key))
	if errors.Is(err, os.ErrNotExist) {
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
	service := keyringServicePrefix + s.profile
	_ = keyring.Delete(service, key)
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
	return strings.TrimSpace(key) != "" && !strings.Contains(key, "..") && !strings.ContainsAny(key, "/\\:\x00")
}

// ErrNotFound indicates no credential is stored for the given key.
var ErrNotFound = errors.New("credential not found")

func readPrivateCredential(path string) (string, error) {
	value, err := os.ReadFile(path)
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
	if err := f.Sync(); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(f.Name(), path)
}
