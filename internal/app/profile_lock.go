package app

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"agentd.dev/agentd/internal/config"
	"github.com/cenkalti/backoff/v4"
)

var errProfileLocked = errors.New("profile lock is held")

func acquireProfileLock(cfg config.Config) (*os.File, error) {
	path := filepath.Join(cfg.DataDir, "daemon.lock")
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, fmt.Errorf("create profile data directory: %w", err)
	}
	// Keep the file after closing it so all contenders lock the same inode.
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open profile lock %q: %w", path, err)
	}
	if err := tryProfileLock(file); err != nil {
		_ = file.Close()
		if errors.Is(err, errProfileLocked) {
			return nil, fmt.Errorf("profile %q daemon is already running (use 'agentd daemon status' to inspect it, or --profile <name> for a separate instance): %w", cfg.Profile, err)
		}
		return nil, fmt.Errorf("acquire profile lock %q: %w", path, err)
	}
	return file, nil
}

func waitProfileLock(ctx context.Context, cfg config.Config, wait time.Duration) (*os.File, error) {
	if wait < 0 {
		return nil, errors.New("wait-for-lock must be non-negative")
	}
	if wait == 0 {
		return acquireProfileLock(cfg)
	}
	ctx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	var last error
	file, err := backoff.RetryWithData(func() (*os.File, error) {
		if err := ctx.Err(); err != nil {
			return nil, backoff.Permanent(err)
		}
		file, err := acquireProfileLock(cfg)
		if err != nil && !errors.Is(err, errProfileLocked) {
			return nil, backoff.Permanent(err)
		}
		last = err
		return file, err
	}, backoff.WithContext(backoff.NewConstantBackOff(100*time.Millisecond), ctx))
	if err != nil {
		return nil, errors.Join(last, err)
	}
	return file, nil
}
