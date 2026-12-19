package acp

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"agentd.dev/agentd/internal/spi"
	"github.com/google/uuid"
)

var _ spi.ContextUsageReader = (*Driver)(nil)

const (
	dshProjCacheVersion   int64 = 7
	dshContextPressureVer int64 = 5
	maxDSHProjCacheBytes  int64 = 4 << 20
	maxDSHContextTokens   int64 = 1_000_000_000
)

type dshProjCacheFile struct {
	Version int64 `json:"version"`
	Record  struct {
		Identity struct {
			Cwd string `json:"cwd"`
		} `json:"identity"`
		Rows struct {
			ContextPressure struct {
				Ver int64 `json:"ver"`
				Val struct {
					PressureTokens int64 `json:"pressureTokens"`
					ContextWindow  int64 `json:"contextWindow"`
				} `json:"val"`
			} `json:"contextPressure"`
		} `json:"rows"`
	} `json:"record"`
}

func (d *Driver) isDSHPreset() bool {
	return d.spec.ID == "dsh" && d.spec.Source == "builtin"
}

// ReadContextUsage reads native contextPressure statistics from DSH's local
// session_projcache when upstream ACP usage_update events were omitted. It is
// strictly read-only and returns (nil, nil) when the cache is absent, invalid,
// mismatched, or outside the queried run's time window.
func (d *Driver) ReadContextUsage(ctx context.Context, query spi.RunUsageQuery) (*spi.ContextUsage, error) {
	if !d.isDSHPreset() || ctx.Err() != nil {
		return nil, nil
	}
	id, ok := parseDSHSessionUUID(query.NativeSessionHandle)
	if !ok || !isCleanAbsPath(query.Workdir) {
		return nil, nil
	}
	dshHome, ok := resolveDSHHome()
	if !ok {
		return nil, nil
	}
	raw, ok := readDSHSessionProjCache(dshHome, id, query)
	if !ok || ctx.Err() != nil {
		return nil, nil
	}
	usage, ok := parseDSHContextPressure(raw, query.Workdir)
	if !ok {
		return nil, nil
	}
	return usage, nil
}

func parseDSHSessionUUID(raw string) (string, bool) {
	if len(raw) != 36 {
		return "", false
	}
	parsed, err := uuid.Parse(raw)
	if err != nil || parsed.String() != raw {
		return "", false
	}
	return raw, true
}

func isCleanAbsPath(p string) bool {
	return p != "" && !strings.ContainsRune(p, 0) && filepath.IsAbs(p)
}

func resolveDSHHome() (string, bool) {
	raw := os.Getenv("DSH_HOME")
	if strings.TrimSpace(raw) == "" {
		home, err := os.UserHomeDir()
		if err != nil || strings.TrimSpace(home) == "" {
			return "", false
		}
		raw = filepath.Join(home, ".dsh")
	}
	if !isCleanAbsPath(raw) {
		return "", false
	}
	return filepath.Clean(raw), true
}

func readDSHSessionProjCache(dshHome, sessionUUID string, query spi.RunUsageQuery) ([]byte, bool) {
	homeInfo, err := os.Lstat(dshHome)
	if err != nil || homeInfo.Mode()&os.ModeSymlink != 0 || !homeInfo.IsDir() {
		return nil, false
	}
	homeRoot, err := os.OpenRoot(dshHome)
	if err != nil {
		return nil, false
	}
	defer func() { _ = homeRoot.Close() }()

	for _, seg := range []string{
		"storages",
		filepath.Join("storages", "session_projcache"),
		filepath.Join("storages", "session_projcache", "sessions"),
	} {
		info, err := homeRoot.Lstat(seg)
		if err != nil || info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
			return nil, false
		}
	}

	relFile := filepath.Join("storages", "session_projcache", "sessions", sessionUUID+".json")
	linfo, err := homeRoot.Lstat(relFile)
	if err != nil || linfo.Mode()&os.ModeSymlink != 0 || !linfo.Mode().IsRegular() {
		return nil, false
	}
	if linfo.Size() <= 0 || linfo.Size() > maxDSHProjCacheBytes {
		return nil, false
	}

	f, err := homeRoot.Open(relFile)
	if err != nil {
		return nil, false
	}
	defer func() { _ = f.Close() }()

	finfo, err := f.Stat()
	if err != nil || !finfo.Mode().IsRegular() || !os.SameFile(linfo, finfo) {
		return nil, false
	}
	if finfo.Size() <= 0 || finfo.Size() > maxDSHProjCacheBytes {
		return nil, false
	}
	if !withinRunWindow(finfo.ModTime(), query) {
		return nil, false
	}

	raw, err := io.ReadAll(io.LimitReader(f, maxDSHProjCacheBytes+1))
	if err != nil || len(raw) == 0 || int64(len(raw)) > maxDSHProjCacheBytes {
		return nil, false
	}
	return raw, true
}

func withinRunWindow(modTime time.Time, query spi.RunUsageQuery) bool {
	if query.StartedAt.IsZero() || modTime.Before(query.StartedAt) {
		return false
	}
	if query.CompletedAt != nil && !query.CompletedAt.IsZero() && modTime.After(*query.CompletedAt) {
		return false
	}
	return true
}

func parseDSHContextPressure(raw []byte, workdir string) (*spi.ContextUsage, bool) {
	var file dshProjCacheFile
	if err := json.Unmarshal(raw, &file); err != nil {
		return nil, false
	}
	if file.Version != dshProjCacheVersion {
		return nil, false
	}
	fileCwd := file.Record.Identity.Cwd
	if !isCleanAbsPath(fileCwd) || canonicalSessionDir(fileCwd) != canonicalSessionDir(workdir) {
		return nil, false
	}
	cp := file.Record.Rows.ContextPressure
	if cp.Ver != dshContextPressureVer {
		return nil, false
	}
	used, window := cp.Val.PressureTokens, cp.Val.ContextWindow
	if used <= 0 || window <= 0 || used > maxDSHContextTokens || window > maxDSHContextTokens {
		return nil, false
	}
	return &spi.ContextUsage{UsedTokens: used, WindowTokens: window}, true
}
