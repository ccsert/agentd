package runtimes

import (
	"os"
	"path/filepath"
)

// PreparationDir is private and has no association with a project. Drivers
// give it to their existing process supervisor for cleanup even on crash.
func PreparationDir(scratch string) (string, error) {
	if scratch != "" {
		scratch = filepath.Join(scratch, "runtime-cfg")
		if err := os.MkdirAll(scratch, 0700); err != nil {
			return "", err
		}
	}
	return os.MkdirTemp(scratch, "prepare-")
}

// LaunchFiles compares metadata only. A login, configuration edit or binary
// replacement invalidates a pending process without reading any credentials.
type LaunchFiles map[string]os.FileInfo

func WatchLaunchFiles(paths ...string) (LaunchFiles, error) {
	files := make(LaunchFiles)
	for _, path := range paths {
		info, err := os.Stat(path)
		if err != nil && !os.IsNotExist(err) {
			return nil, err
		}
		files[path] = info
	}
	return files, nil
}

func (files LaunchFiles) Unchanged() bool {
	for path, previous := range files {
		info, err := os.Stat(path)
		if previous == nil && os.IsNotExist(err) {
			continue
		}
		if err != nil || previous == nil || !os.SameFile(info, previous) || info.Size() != previous.Size() || !info.ModTime().Equal(previous.ModTime()) {
			return false
		}
	}
	return true
}

// HasLaunchConfig also rejects symlinks and indeterminate paths.
func HasLaunchConfig(dir string, names ...string) bool {
	for _, name := range names {
		if _, err := os.Lstat(filepath.Join(dir, name)); !os.IsNotExist(err) {
			return true
		}
	}
	return false
}
