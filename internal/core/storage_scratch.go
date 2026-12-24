package core

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

// scratchSpace tracks staging files shared by snapshot transfers and scratch GC.
type scratchSpace struct {
	dir   string
	mu    sync.Mutex
	inUse map[string]struct{}
}

var scratchKinds = []struct {
	name string
	kind pb.ManagedArtifactKind
}{
	{"skills", pb.ManagedArtifactKind_MANAGED_ARTIFACT_KIND_SKILL_PROJECTION},
	{"runtime-cfg", pb.ManagedArtifactKind_MANAGED_ARTIFACT_KIND_RUNTIME_CONFIG},
	{"staging", pb.ManagedArtifactKind_MANAGED_ARTIFACT_KIND_STAGING},
	{"sandboxes", pb.ManagedArtifactKind_MANAGED_ARTIFACT_KIND_STAGING},
}

func (s *scratchSpace) stagingFile(name string) (*os.File, func(), error) {
	if s.dir == "" {
		return nil, nil, unsupportedSessionOption("snapshot staging is unavailable")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	dir := filepath.Join(s.dir, "staging")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, nil, err
	}
	for _, path := range []string{s.dir, dir} {
		if err := privateScratchDir(path); err != nil {
			return nil, nil, err
		}
	}
	var f *os.File
	var err error
	if strings.Contains(name, "*") {
		f, err = os.CreateTemp(dir, name)
	} else {
		f, err = os.OpenFile(filepath.Join(dir, name), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	}
	if err != nil {
		return nil, nil, err
	}
	if s.inUse == nil {
		s.inUse = make(map[string]struct{})
	}
	path := artifactPathKey(f.Name())
	s.inUse[path] = struct{}{}
	return f, func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		_ = f.Close()
		_ = os.Remove(f.Name())
		delete(s.inUse, path)
	}, nil
}

func privateScratchDir(path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !info.IsDir() || runtime.GOOS != "windows" && info.Mode().Perm()&0o077 != 0 {
		return fmt.Errorf("%s must be a private directory", path)
	}
	return nil
}

func (k *Kernel) ReconcileScratch(ctx context.Context) (int, error) {
	count, _, err := k.sweepScratch(ctx, time.Time{}, false, false, nil)
	return count, err
}

func (k *Kernel) sweepScratch(ctx context.Context, cutoff time.Time, dryRun, busy bool, protected map[string]struct{}) (int, int64, error) {
	if k.scratchDir() == "" {
		return 0, 0, nil
	}
	k.storage.scratch.mu.Lock()
	defer k.storage.scratch.mu.Unlock()
	if err := privateScratchDir(k.scratchDir()); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, 0, nil
		}
		return 0, 0, err
	}
	root, err := os.OpenRoot(k.scratchDir())
	if err != nil {
		return 0, 0, err
	}
	defer root.Close()
	var count int
	var total int64
	var failures error
	if cutoff.IsZero() {
		n, _, err := k.sweepScratchGroup(ctx, root, "ephemeral", cutoff, dryRun, protected)
		count += n
		failures = errors.Join(failures, err)
	}
	for _, group := range scratchKinds {
		// Drivers can allocate runtime config without registering each path.
		if busy && group.name == "runtime-cfg" {
			continue
		}
		n, bytes, err := k.sweepScratchGroup(ctx, root, group.name, cutoff, dryRun, protected)
		count += n
		total += bytes
		failures = errors.Join(failures, err)
	}
	return count, total, failures
}

func (k *Kernel) sweepScratchGroup(ctx context.Context, root *os.Root, name string, cutoff time.Time, dryRun bool, protected map[string]struct{}) (int, int64, error) {
	info, err := root.Lstat(name)
	if errors.Is(err, os.ErrNotExist) {
		return 0, 0, nil
	}
	if err != nil {
		return 0, 0, err
	}
	if !info.IsDir() {
		return 0, 0, fmt.Errorf("invalid scratch directory %s", name)
	}
	dir, err := root.Open(name)
	if err != nil {
		return 0, 0, err
	}
	defer dir.Close()
	var count int
	var bytes int64
	var failures error
	for {
		entries, readErr := dir.ReadDir(128)
		for _, entry := range entries {
			if err := ctx.Err(); err != nil {
				return count, bytes, errors.Join(failures, err)
			}
			child := filepath.Join(name, entry.Name())
			path := filepath.Join(k.scratchDir(), child)
			key := artifactPathKey(path)
			_, inUse := k.storage.scratch.inUse[key]
			if inUse || overlapsAnyPath(key, protected) {
				continue
			}
			info, err := entry.Info()
			if err != nil || !cutoff.IsZero() && info.ModTime().After(cutoff) {
				failures = errors.Join(failures, err)
				continue
			}
			var size int64
			if !cutoff.IsZero() {
				_, size, err = diskArtifactSize(ctx, path)
				if err != nil {
					failures = errors.Join(failures, err)
					continue
				}
			}
			if !dryRun {
				if err := root.RemoveAll(child); err != nil {
					failures = errors.Join(failures, err)
					continue
				}
				if name == "skills" {
					updateArtifactStatus(ctx, k.store, pathArtifactID(artifactSkill, path), artifactCleaned)
				}
			}
			count++
			bytes += size
		}
		if readErr != nil {
			if !errors.Is(readErr, io.EOF) {
				failures = errors.Join(failures, readErr)
			}
			return count, bytes, failures
		}
	}
}
