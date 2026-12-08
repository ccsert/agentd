package credentials

import (
	"path/filepath"
	"regexp"
	"strings"
)

var vaultSecretKey = regexp.MustCompile(`^vault:([a-z][a-z0-9_-]{0,63}|__salt__)$`)

func (s *Store) vaultSecretPath(key string) string {
	return filepath.Join(s.fallbackDir, "vault", strings.TrimPrefix(key, "vault:")+".secret")
}

func (s *Store) getVaultSecret(key string) (string, error) {
	return readPrivateCredential(s.vaultSecretPath(key))
}

func (s *Store) setVaultSecret(key, value string) error {
	return writePrivateCredential(s.vaultSecretPath(key), value)
}
