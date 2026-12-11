package credentials

import (
	"crypto/aes"
	"crypto/cipher"
	"encoding/base64"
	"errors"
	"fmt"
	"path/filepath"
	"strings"

	"agentd.dev/agentd/internal/filelock"
)

const envelopePrefix = "agentd-aead-v1:"

var errInvalidEnvelope = errors.New("invalid or unauthentic credential envelope")

// EncryptionBackend reports the last DEK source resolved by this Store. It is
// empty until an encrypted credential operation has resolved a key.
func (s *Store) EncryptionBackend() string {
	backend, _ := s.backend.Load().(string)
	return backend
}

func (s *Store) getEncrypted(key, path string) (string, error) {
	value, err := readPrivateCredential(path)
	if err != nil {
		return "", err
	}
	encoded, encrypted := strings.CutPrefix(value, envelopePrefix)
	if !encrypted {
		return value, nil
	}
	payload, err := base64.StdEncoding.Strict().DecodeString(encoded)
	if err != nil {
		return "", errInvalidEnvelope
	}
	aead, err := s.encryptionAEAD(false)
	if err != nil {
		return "", err
	}
	plaintext, err := aead.Open(nil, nil, payload, s.envelopeAAD(key))
	if err != nil {
		return "", errInvalidEnvelope
	}
	return string(plaintext), nil
}

func (s *Store) setEncrypted(key, path, value string) error {
	// Hold the profile lock until the ciphertext is published. A second process
	// must see either the same DEK or evidence that it must recover that DEK.
	release, err := filelock.Acquire(filepath.Join(s.fallbackDir, ".dek.lock"))
	if err != nil {
		return fmt.Errorf("lock credential encryption: %w", err)
	}
	defer release()
	aead, err := s.encryptionAEAD(true)
	if err != nil {
		return err
	}
	payload := aead.Seal(nil, nil, []byte(value), s.envelopeAAD(key))
	return writePrivateCredential(path, envelopePrefix+base64.StdEncoding.EncodeToString(payload))
}

func (s *Store) envelopeAAD(key string) []byte {
	return []byte(envelopePrefix + s.service + "\x00" + key)
}

func (s *Store) encryptionAEAD(create bool) (cipher.AEAD, error) {
	dek, backend, err := s.encryptionDEK(create)
	if err != nil {
		return nil, fmt.Errorf("load credential encryption key: %w", err)
	}
	block, err := aes.NewCipher(dek)
	if err != nil {
		return nil, err
	}
	// Seal prepends a fresh 96-bit random nonce and Open consumes it.
	aead, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		return nil, err
	}
	s.backend.Store(backend)
	return aead, nil
}
