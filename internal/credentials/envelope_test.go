package credentials

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"

	"github.com/zalando/go-keyring"
)

const (
	testVaultKey  = "vault:primary"
	testPluginKey = "plugin:agentd-hook-fixture:signing_key"
	testSecret    = " \t-----BEGIN PRIVATE KEY-----\r\nfixture secret bytes 证书 🔑\n-----END PRIVATE KEY-----\n\x00\xff\n"
)

func unsetMasterKey(t *testing.T) {
	t.Helper()
	t.Setenv(masterKeyEnv, "")
	if err := os.Unsetenv(masterKeyEnv); err != nil {
		t.Fatal(err)
	}
}

func TestEncryptedCredentialsWithKeyring(t *testing.T) {
	unsetMasterKey(t)
	keyring.MockInit()
	dir := t.TempDir()
	store := NewStore("fixture", dir)
	if store.EncryptionBackend() != "" {
		t.Fatal("a new Store has not resolved any encryption key")
	}
	for _, item := range []struct{ key, path, value string }{
		{testVaultKey, store.vaultSecretPath(testVaultKey), testSecret},
		{testPluginKey, store.pluginOptionPath(testPluginKey), testSecret},
		{"vault:empty", store.vaultSecretPath("vault:empty"), ""},
	} {
		mustSetCredential(t, store, item.key, item.value)
		first := readEnvelope(t, item.path)
		mustSetCredential(t, store, item.key, item.value)
		second := readEnvelope(t, item.path)
		if bytes.Equal(first[:12], second[:12]) || len(first) != 12+len(item.value)+16 {
			t.Fatal("expected a fresh 96-bit nonce and a 128-bit GCM tag")
		}
		peer := NewStore("fixture", dir)
		checkCredential(t, peer, item.key, item.value, nil)
		if peer.EncryptionBackend() != "keyring" {
			t.Fatalf("reader backend = %q", peer.EncryptionBackend())
		}
	}
	encoded, err := keyring.Get(store.service, keyringDEK)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := decodeDEK(encoded); err != nil || store.EncryptionBackend() != "keyring" {
		t.Fatalf("invalid keyring DEK or backend: %v", err)
	}
	checkAbsent(t, filepath.Join(store.fallbackDir, dekFilename))
	for _, key := range []string{testVaultKey, testPluginKey} {
		if _, err := keyring.Get(store.service, key); !errors.Is(err, keyring.ErrNotFound) {
			t.Fatalf("expected only the DEK in keyring: %v", err)
		}
	}
}

func TestEncryptedCredentialsWithMasterKey(t *testing.T) {
	keyring.MockInit()
	dir := t.TempDir()
	store := NewStore("fixture", dir)
	master := bytes.Repeat([]byte{0x1a}, dekSize)
	t.Setenv(masterKeyEnv, hex.EncodeToString(master))
	mustSetCredential(t, store, testVaultKey, testSecret)
	readEnvelope(t, store.vaultSecretPath(testVaultKey))
	checkCredential(t, store, testVaultKey, testSecret, nil)
	if store.EncryptionBackend() != "env" {
		t.Fatalf("backend = %q", store.EncryptionBackend())
	}
	checkAbsent(t, filepath.Join(store.fallbackDir, dekFilename))
	if _, err := keyring.Get(store.service, keyringDEK); !errors.Is(err, keyring.ErrNotFound) {
		t.Fatalf("environment mode wrote to the keyring: %v", err)
	}
	for _, encoding := range []*base64.Encoding{base64.StdEncoding, base64.RawStdEncoding} {
		t.Setenv(masterKeyEnv, encoding.EncodeToString(master))
		checkCredential(t, NewStore("fixture", dir), testVaultKey, testSecret, nil)
	}
	t.Setenv(masterKeyEnv, strings.Repeat("3", 64))
	checkCredential(t, store, testVaultKey, "", errInvalidEnvelope)
	t.Setenv(masterKeyEnv, "invalid explicit key")
	if got, err := store.Get(testVaultKey); got != "" || err == nil || !strings.Contains(err.Error(), masterKeyEnv) || strings.Contains(err.Error(), "invalid explicit key") {
		t.Fatalf("invalid key did not fail closed: %v", err)
	}
	if err := store.Set(testPluginKey, testSecret); err == nil {
		t.Fatal("accepted invalid master key for a write")
	}
	checkAbsent(t, store.pluginOptionPath(testPluginKey))
}

func TestHeadlessEncryptionKeepsLocalDEK(t *testing.T) {
	unsetMasterKey(t)
	keyring.MockInitWithError(errors.New("test keyring unavailable"))
	dir := t.TempDir()
	store := NewStore("headless", dir)
	mustSetCredential(t, store, testPluginKey, testSecret)
	readEnvelope(t, store.pluginOptionPath(testPluginKey))
	path := filepath.Join(store.fallbackDir, dekFilename)
	checkPrivateMode(t, path)
	if store.EncryptionBackend() != "file_fallback" {
		t.Fatalf("backend = %q", store.EncryptionBackend())
	}
	keyring.MockInit()
	peer := NewStore("headless", dir)
	checkCredential(t, peer, testPluginKey, testSecret, nil)
	mustSetCredential(t, peer, testVaultKey, testSecret)
	readEnvelope(t, store.vaultSecretPath(testVaultKey))
	if peer.EncryptionBackend() != "file_fallback" {
		t.Fatalf("reopened backend = %q", peer.EncryptionBackend())
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if got, err := peer.Get(testPluginKey); got != "" || err == nil || errors.Is(err, ErrNotFound) {
		t.Fatalf("missing DEK did not fail closed: %v", err)
	}
	if err := peer.Set("vault:new_secret", testSecret); err == nil {
		t.Fatal("missing DEK was silently replaced")
	}
	checkAbsent(t, path)
	if _, err := keyring.Get(store.service, keyringDEK); !errors.Is(err, keyring.ErrNotFound) {
		t.Fatalf("missing local DEK was replaced by a keyring entry: %v", err)
	}
}

func TestKeyringOutageKeepsExistingCiphertext(t *testing.T) {
	unsetMasterKey(t)
	keyring.MockInit()
	store := NewStore("fixture", t.TempDir())
	mustSetCredential(t, store, testVaultKey, testSecret)
	keyringUnavailable := errors.New("test keyring unavailable")
	keyring.MockInitWithError(keyringUnavailable)
	checkCredential(t, store, testVaultKey, "", keyringUnavailable)
	if err := store.Set(testPluginKey, "new"); !errors.Is(err, keyringUnavailable) {
		t.Fatalf("write during keyring outage: %v", err)
	}
	checkAbsent(t, filepath.Join(store.fallbackDir, dekFilename))
	checkAbsent(t, store.pluginOptionPath(testPluginKey))
}

func TestEnvelopeRejectsTamperingAndAADSubstitution(t *testing.T) {
	unsetMasterKey(t)
	keyring.MockInit()
	dir := t.TempDir()
	store := NewStore("fixture", dir)
	mustSetCredential(t, store, testVaultKey, testSecret)
	path := store.vaultSecretPath(testVaultKey)
	payload := readEnvelope(t, path)
	const otherKey = "vault:secondary"
	writeTestCredential(t, store.vaultSecretPath(otherKey), envelopePrefix+base64.StdEncoding.EncodeToString(payload))
	checkCredential(t, store, otherKey, "", errInvalidEnvelope)
	// Even with identical DEKs, the other Profile cannot authenticate the file.
	other := NewStore("other-profile", dir)
	encoded, err := keyring.Get(store.service, keyringDEK)
	if err != nil {
		t.Fatal(err)
	}
	if err := keyring.Set(other.service, keyringDEK, encoded); err != nil {
		t.Fatal(err)
	}
	checkCredential(t, other, testVaultKey, "", errInvalidEnvelope)
	payload[12] ^= 1
	for _, value := range []string{envelopePrefix + base64.StdEncoding.EncodeToString(payload), envelopePrefix + "***", envelopePrefix + "AA==", envelopePrefix} {
		writeTestCredential(t, path, value)
		checkCredential(t, store, testVaultKey, "", errInvalidEnvelope)
	}
}

func TestLegacyCredentialReadAndUpgrade(t *testing.T) {
	unsetMasterKey(t)
	keyring.MockInit()
	store := NewStore("fixture", t.TempDir())
	fixtures := []struct{ key, path string }{
		{testVaultKey, store.vaultSecretPath(testVaultKey)},
		{testPluginKey, store.pluginOptionPath(testPluginKey)},
	}
	for _, item := range fixtures {
		writeTestCredential(t, item.path, testSecret)
		checkCredential(t, store, item.key, testSecret, nil)
		raw, err := os.ReadFile(item.path)
		if err != nil || string(raw) != testSecret {
			t.Fatalf("legacy read unexpectedly rewrote the file: %v", err)
		}
	}
	if _, err := keyring.Get(store.service, keyringDEK); !errors.Is(err, keyring.ErrNotFound) {
		t.Fatalf("legacy reads initialized a keyring DEK: %v", err)
	}
	for _, item := range fixtures {
		mustSetCredential(t, store, item.key, testSecret)
		readEnvelope(t, item.path)
		checkCredential(t, store, item.key, testSecret, nil)
	}
}

func TestConcurrentEncryptedCredentials(t *testing.T) {
	unsetMasterKey(t)
	keyring.MockInitWithError(errors.New("test keyring unavailable"))
	dir := t.TempDir()
	shared := NewStore("fixture", dir)
	var workers sync.WaitGroup
	const iterations = 12
	for i := range iterations {
		workers.Go(func() {
			own := NewStore("fixture", dir)
			key := fmt.Sprintf("vault:key_%d", i)
			for range iterations {
				if err := own.Set(key, testSecret); err != nil {
					t.Error(err)
					return
				}
				if err := own.Set(testPluginKey, testSecret); err != nil {
					t.Error(err)
					return
				}
				for _, name := range []string{key, testPluginKey} {
					if got, err := shared.Get(name); got != testSecret || err != nil || shared.EncryptionBackend() != "file_fallback" {
						t.Errorf("concurrent read failed: %v", err)
						return
					}
				}
			}
		})
	}
	workers.Wait()
}

func mustSetCredential(t *testing.T, store *Store, key, value string) {
	t.Helper()
	if err := store.Set(key, value); err != nil {
		t.Fatal(err)
	}
}

func checkCredential(t *testing.T, store *Store, key, value string, wantErr error) {
	t.Helper()
	if got, err := store.Get(key); got != value || !errors.Is(err, wantErr) {
		t.Fatalf("get %s did not return the expected value and error: got error %v, want %v", key, err, wantErr)
	}
}

func checkAbsent(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Stat(path); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("expected %s to be absent: %v", path, err)
	}
}

func checkPrivateMode(t *testing.T, path string) {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "windows" && info.Mode().Perm() != 0o600 {
		t.Fatalf("mode of %s = %o, want 0600", path, info.Mode().Perm())
	}
}

func readEnvelope(t *testing.T, path string) []byte {
	t.Helper()
	checkPrivateMode(t, path)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	encoded, found := strings.CutPrefix(string(data), envelopePrefix)
	if !found || bytes.Contains(data, []byte("fixture secret bytes")) {
		t.Fatal("expected a versioned envelope without plaintext")
	}
	payload, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil || len(payload) < 28 || bytes.Contains(payload, []byte("fixture secret bytes")) {
		t.Fatalf("invalid encoded payload: %v", err)
	}
	return payload
}

func writeTestCredential(t *testing.T, path, value string) {
	t.Helper()
	if err := writePrivateCredential(path, value); err != nil {
		t.Fatal(err)
	}
}
