package credentials

import (
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/zalando/go-keyring"
)

const (
	masterKeyEnv = "AGENTD_MASTER_KEY"
	keyringDEK   = "vault_dek_v1"
	dekFilename  = ".dek.key"
	dekSize      = 32
)

var fallbackWarning sync.Once

func (s *Store) encryptionDEK(create bool) ([]byte, string, error) {
	if s.service == "" {
		return nil, "", errors.New("cannot determine credential profile scope")
	}
	if value, ok := os.LookupEnv(masterKeyEnv); ok {
		dek, err := s.deriveDEK(value)
		return dek, "env", err
	}
	// Once a profile falls back to a local DEK, keep using it after the
	// keyring becomes available again. Replacing it would strand ciphertext.
	path := filepath.Join(s.fallbackDir, dekFilename)
	raw, err := os.ReadFile(path)
	if err == nil {
		dek, err := decodeDEK(string(raw))
		if err == nil {
			s.warnLocalDEK()
		}
		return dek, "file_fallback", err
	}
	if !errors.Is(err, os.ErrNotExist) {
		return nil, "", fmt.Errorf("read local DEK: %w", err)
	}
	if s.disableKeyring {
		err := errors.New("system keyring disabled")
		if !create {
			return nil, "", err
		}
		return s.createDEK(path, err)
	}
	encoded, keyringErr := keyring.Get(s.service, keyringDEK)
	if keyringErr == nil {
		dek, err := decodeDEK(encoded)
		return dek, "keyring", err
	}
	if !create {
		return nil, "", fmt.Errorf("recover the profile DEK or configure its original %s: %w", masterKeyEnv, keyringErr)
	}
	return s.createDEK(path, keyringErr)
}

func (s *Store) deriveDEK(value string) ([]byte, error) {
	master, err := hex.DecodeString(value)
	if err != nil || len(master) != dekSize {
		master, err = decodeDEK(value)
		if err != nil {
			return nil, errors.New("AGENTD_MASTER_KEY must encode 32 bytes as hex or standard base64")
		}
	}
	return hkdf.Key(sha256.New, master, nil, "agentd credential DEK v1\x00"+s.service, dekSize)
}

func decodeDEK(encoded string) ([]byte, error) {
	encoding := base64.RawStdEncoding
	if strings.HasSuffix(encoded, "=") {
		encoding = base64.StdEncoding
	}
	dek, err := encoding.Strict().DecodeString(encoded)
	if err != nil || len(dek) != dekSize {
		return nil, errors.New("invalid encoded credential DEK")
	}
	return dek, nil
}

func (s *Store) createDEK(path string, keyringErr error) ([]byte, string, error) {
	// A missing or temporarily inaccessible DEK must not be replaced while
	// credentials still depend on it.
	exists, err := s.hasEncryptedCredentials()
	if err != nil {
		return nil, "", fmt.Errorf("check for existing credential envelopes: %w", err)
	}
	if exists {
		return nil, "", fmt.Errorf("existing credentials require their original DEK: %w", keyringErr)
	}
	dek := make([]byte, dekSize)
	if _, err := rand.Read(dek); err != nil {
		return nil, "", err
	}
	encoded := base64.StdEncoding.EncodeToString(dek)
	// Only replace an entry the keyring reported missing. An unavailable
	// keyring may still contain a DEK that we cannot read right now.
	if errors.Is(keyringErr, keyring.ErrNotFound) {
		if err := keyring.Set(s.service, keyringDEK, encoded); err == nil {
			return dek, "keyring", nil
		}
	}
	if err := writePrivateCredential(path, encoded); err != nil {
		return nil, "", fmt.Errorf("store local DEK: %w", err)
	}
	s.warnLocalDEK()
	return dek, "file_fallback", nil
}

func (s *Store) warnLocalDEK() {
	fallbackWarning.Do(func() {
		slog.Warn("credential encryption uses a local DEK protected by file permissions", "backend", "file_fallback", "service", s.service)
	})
}

func (s *Store) hasEncryptedCredentials() (bool, error) {
	for _, dir := range []string{"vault", "plugin"} {
		root := filepath.Join(s.fallbackDir, dir)
		found := false
		err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
			if errors.Is(err, os.ErrNotExist) {
				return nil
			}
			if err != nil || !entry.Type().IsRegular() || !strings.HasSuffix(path, ".secret") {
				return err
			}
			found, err = hasEnvelopePrefix(path)
			if found {
				return fs.SkipAll
			}
			return err
		})
		if found || err != nil {
			return found, err
		}
	}
	return false, nil
}

func hasEnvelopePrefix(path string) (bool, error) {
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer f.Close()
	var prefix [len(envelopePrefix)]byte
	_, err = io.ReadFull(f, prefix[:])
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return false, nil
	}
	return string(prefix[:]) == envelopePrefix, err
}
