package localnet

import (
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

const tokenBytes = 32

// EnsureLocalToken returns the profile token, creating it on first use.
func EnsureLocalToken(path string) (string, error) {
	token, err := ReadLocalToken(path)
	if !errors.Is(err, os.ErrNotExist) {
		return token, err
	}

	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", fmt.Errorf("create local token directory: %w", err)
	}
	var secret [tokenBytes]byte
	rand.Read(secret[:])
	token = base64.RawURLEncoding.EncodeToString(secret[:])
	f, err := createTokenFile(dir)
	if err != nil {
		return "", fmt.Errorf("create local token: %w", err)
	}
	defer os.Remove(f.Name())
	_, writeErr := io.WriteString(f, token+"\n")
	if err := errors.Join(writeErr, f.Sync(), f.Close()); err != nil {
		return "", fmt.Errorf("write local token: %w", err)
	}
	// A link publishes the fully written token atomically without replacing
	// the winner if two daemons start with the same profile.
	if err := os.Link(f.Name(), path); err != nil {
		if errors.Is(err, os.ErrExist) {
			return ReadLocalToken(path)
		}
		return "", fmt.Errorf("publish local token: %w", err)
	}
	return token, nil
}

func ReadLocalToken(path string) (string, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return "", err
	}
	if !info.Mode().IsRegular() {
		return "", errors.New("local token must be a regular file")
	}

	f, err := openTokenFile(path)
	if err != nil {
		return "", fmt.Errorf("open local token: %w", err)
	}
	defer f.Close()
	opened, err := f.Stat()
	if err != nil {
		return "", err
	}
	if !os.SameFile(info, opened) {
		return "", errors.New("local token file changed")
	}
	if err := checkTokenAccess(f, opened); err != nil {
		return "", err
	}
	size := base64.RawURLEncoding.EncodedLen(tokenBytes)
	raw, err := io.ReadAll(io.LimitReader(f, int64(size+3)))
	if err != nil {
		return "", fmt.Errorf("read local token: %w", err)
	}
	token := strings.TrimSuffix(strings.TrimSuffix(string(raw), "\n"), "\r")
	decoded, err := base64.RawURLEncoding.Strict().DecodeString(token)
	if err != nil || len(token) != size || len(decoded) != tokenBytes {
		return "", errors.New("invalid local token file")
	}
	return token, nil
}
