package vault

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/credentials"
)

const indexVersion = 1

type profileVault struct {
	indexPath string
	store     *credentials.Store
	index     VaultIndex
}

// All callers hold the profile's file lock, including readers. A pending
// change contains metadata only. After interruption the credential's state
// determines whether to commit that change or discard it.
type pendingChange struct {
	Name string      `json:"name"`
	Next *SecretMeta `json:"next,omitempty"`
}

func openVault(cfg config.Config) (*profileVault, func() error, error) {
	if cfg.DataDir == "" {
		return nil, nil, errors.New("vault requires a profile data directory")
	}
	if err := os.MkdirAll(cfg.DataDir, 0o700); err != nil {
		return nil, nil, err
	}
	lock, err := os.OpenFile(filepath.Join(cfg.DataDir, "vault.lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, nil, err
	}
	v := &profileVault{
		indexPath: filepath.Join(cfg.DataDir, "vault-index.json"),
		store:     credentials.NewStore(cfg.Profile, cfg.DataDir),
		index:     VaultIndex{Version: indexVersion, Secrets: make(map[string]SecretMeta)},
	}
	if err := lockFile(lock); err != nil {
		lock.Close()
		return nil, nil, fmt.Errorf("lock vault: %w", err)
	}
	if err := v.load(); err != nil {
		lock.Close()
		return nil, nil, err
	}
	return v, lock.Close, nil
}

func (v *profileVault) load() error {
	var index VaultIndex
	if err := readJSON(v.indexPath, &index); err == nil {
		v.index = index
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if v.index.Version != indexVersion || v.index.Secrets == nil {
		return errors.New("invalid vault index version or entries")
	}
	for name, meta := range v.index.Secrets {
		if !validMeta(name, meta) {
			return errors.New("invalid vault index entry")
		}
	}
	return v.recoverPending()
}

func validMeta(name string, meta SecretMeta) bool {
	return ValidateName(name) == nil && name == meta.Name && meta.Placeholder == FormatPlaceholder(name) &&
		ValidateEnvVar(meta.EnvVar) == nil && meta.Version > 0
}

func (v *profileVault) pendingPath() string { return v.indexPath + ".pending" }

func (v *profileVault) recoverPending() error {
	var change pendingChange
	if err := readJSON(v.pendingPath(), &change); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	if ValidateName(change.Name) != nil || (change.Next != nil && !validMeta(change.Name, *change.Next)) {
		return errors.New("invalid pending vault change")
	}
	value, err := v.store.Get(credentialKey(change.Name))
	if err != nil && !errors.Is(err, credentials.ErrNotFound) {
		return err
	}
	if change.Next == nil && errors.Is(err, credentials.ErrNotFound) {
		return v.commit(change)
	}
	if change.Next != nil && err == nil {
		salt, err := v.salt(false)
		if err != nil {
			return err
		}
		if fingerprint(salt, change.Name, value) == change.Next.Fingerprint {
			return v.commit(change)
		}
	}
	return os.Remove(v.pendingPath())
}

func (v *profileVault) commit(change pendingChange) error {
	if change.Next == nil {
		delete(v.index.Secrets, change.Name)
	} else {
		v.index.Secrets[change.Name] = *change.Next
	}
	if err := writeJSON(v.indexPath, v.index); err != nil {
		return err
	}
	return os.Remove(v.pendingPath())
}

func readJSON(path string, dest any) error {
	raw, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(raw, dest); err != nil {
		return errors.New("invalid vault metadata JSON")
	}
	return nil
}

func writeJSON(path string, value any) error {
	raw, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	return writeAtomic(path, append(raw, '\n'), 0o600)
}

func writeAtomic(path string, data []byte, mode os.FileMode) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".vault-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	defer f.Close()
	if _, err := f.Write(data); err != nil {
		return err
	}
	if err := f.Chmod(mode); err != nil {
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
