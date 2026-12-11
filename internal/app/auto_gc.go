package app

import (
	"context"
	"errors"
	"io/fs"
	"log/slog"
	"math"
	"path/filepath"
	"sync"
	"time"

	"agentd.dev/agentd/internal/config"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

const autoGCMinPressureRetention = 24 * time.Hour

type autoGCScheduler struct {
	config config.Config
	runGC  func(context.Context, *pb.RunGCRequest) (*pb.RunGCResponse, error)
	logger *slog.Logger
}

func (s autoGCScheduler) start(parent context.Context, interval time.Duration) func() {
	ctx, cancel := context.WithCancel(parent)
	var workers sync.WaitGroup
	workers.Go(func() {
		timer := time.NewTimer(interval)
		defer timer.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-timer.C:
				if ctx.Err() != nil {
					return
				}
				s.collect(ctx)
				// Measure from completion so slow passes do not trigger catch-up work.
				timer.Reset(interval)
			}
		}
	})
	return func() {
		cancel()
		workers.Wait()
	}
}

func (s autoGCScheduler) collect(ctx context.Context) {
	retention := s.config.AutoGCRetention()
	if !s.prune(ctx, "retention", retention) || s.config.AutoGCMaxBytes == 0 || ctx.Err() != nil {
		return
	}
	used, err := managedDirectoryBytes(ctx, s.config)
	if err != nil {
		if ctx.Err() == nil {
			s.logger.Warn("automatic GC could not measure managed storage", "profile", s.config.Profile, "error", err)
		}
		return
	}
	if used <= s.config.AutoGCMaxBytes || ctx.Err() != nil {
		return
	}
	shorter := max(autoGCMinPressureRetention, retention/2)
	s.logger.Warn("automatic GC storage watermark exceeded", "profile", s.config.Profile,
		"used_bytes", used, "max_bytes", s.config.AutoGCMaxBytes, "retention_hours", shorter.Hours())
	if shorter < retention {
		s.prune(ctx, "capacity", shorter)
	}
}

func (s autoGCScheduler) prune(ctx context.Context, trigger string, retention time.Duration) bool {
	if ctx.Err() != nil {
		return false
	}
	result, err := s.runGC(ctx, &pb.RunGCRequest{OlderThanSeconds: int64(retention / time.Second), PruneWorktrees: true})
	if err != nil {
		if ctx.Err() == nil {
			s.logger.Warn("automatic GC failed", "profile", s.config.Profile, "trigger", trigger, "error", err)
		}
		return false
	}
	level := slog.LevelInfo
	if len(result.GetWarnings()) > 0 {
		level = slog.LevelWarn
	}
	s.logger.Log(ctx, level, "automatic GC completed", "profile", s.config.Profile, "trigger", trigger,
		"retention_hours", retention.Hours(), "deleted_runs", result.GetDeletedRuns(),
		"deleted_records", result.GetDeletedRecords(), "freed_bytes", result.GetFreedBytes(),
		"pruned_worktrees", result.GetPrunedWorktrees(), "pruned_repo_caches", result.GetPrunedRepoCaches(),
		"pruned_skill_caches", result.GetPrunedSkillCaches(), "warning_count", len(result.GetWarnings()))
	return true
}

func managedDirectoryBytes(ctx context.Context, cfg config.Config) (int64, error) {
	roots := make(map[string]struct{}, 4)
	for _, path := range []string{cfg.EffectiveArtifactsDir(), cfg.EffectiveScratchDir(), cfg.RepoCacheDir(), cfg.WorktreesDir()} {
		root, err := canonicalGCPath(path)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return 0, err
		}
		roots[root] = struct{}{}
	}

	var database string
	dataDir, err := canonicalGCPath(cfg.DataDir)
	if err == nil {
		database = filepath.Join(dataDir, filepath.Base(cfg.StateDBPath()))
	} else if !errors.Is(err, fs.ErrNotExist) {
		return 0, err
	}
	var total int64
	for root := range roots {
		if hasManagedParent(root, roots) {
			continue
		}
		err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, visitErr error) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if errors.Is(visitErr, fs.ErrNotExist) {
				return nil // Runs may remove scratch files during the walk.
			}
			if visitErr != nil {
				return visitErr
			}
			if !entry.Type().IsRegular() || path == database || path == database+"-wal" || path == database+"-shm" || path == database+"-journal" {
				return nil
			}
			info, err := entry.Info()
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			if err != nil {
				return err
			}
			total += min(math.MaxInt64-total, info.Size())
			return nil
		})
		if err != nil {
			return 0, err
		}
	}
	return total, ctx.Err()
}

func canonicalGCPath(path string) (string, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	return filepath.EvalSymlinks(abs)
}

func hasManagedParent(path string, roots map[string]struct{}) bool {
	for parent := filepath.Dir(path); parent != path; parent = filepath.Dir(path) {
		if _, ok := roots[parent]; ok {
			return true
		}
		path = parent
	}
	return false
}
