package acp

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
)

const testDSHSessionUUID = "11111111-2222-4333-8444-555555555555"

func dshBuiltinDriver() *Driver {
	for _, spec := range BuiltinPresets() {
		if spec.ID == "dsh" {
			return New(spec)
		}
	}
	panic("dsh builtin preset not found")
}

func writeDSHCache(t *testing.T, dshHome, uuid string, body []byte, mtime time.Time) string {
	t.Helper()
	dir := filepath.Join(dshHome, "storages", "session_projcache", "sessions")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatalf("mkdir cache dir: %v", err)
	}
	path := filepath.Join(dir, uuid+".json")
	if err := os.WriteFile(path, body, 0o600); err != nil {
		t.Fatalf("write cache file: %v", err)
	}
	if !mtime.IsZero() {
		if err := os.Chtimes(path, mtime, mtime); err != nil {
			t.Fatalf("chtimes cache file: %v", err)
		}
	}
	return path
}

func validDSHCacheJSON(cwd string, pressureTokens, contextWindow any) []byte {
	return []byte(fmt.Sprintf(`{
		"version": 7,
		"extraTop": "ignored",
		"record": {
			"identity": {"cwd": %q, "sessionId": "ignored"},
			"rows": {
				"otherRow": {"ver": 1, "val": {"totalTokens": 999999}},
				"contextPressure": {
					"ver": 5,
					"val": {
						"pressureTokens": %v,
						"contextWindow": %v,
						"extra": true
					}
				}
			}
		}
	}`, cwd, pressureTokens, contextWindow))
}

func TestDSHContextUsageValidAndHomeFallback(t *testing.T) {
	driver := dshBuiltinDriver()
	workdir := t.TempDir()
	start := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)
	mod := start.Add(30 * time.Second)
	end := start.Add(60 * time.Second)

	t.Run("explicit DSH_HOME", func(t *testing.T) {
		dshHome := t.TempDir()
		t.Setenv("DSH_HOME", dshHome)
		writeDSHCache(t, dshHome, testDSHSessionUUID, validDSHCacheJSON(workdir, 14099, 200000), mod)

		got, err := driver.ReadContextUsage(t.Context(), spi.RunUsageQuery{
			RuntimeID:           "dsh",
			NativeSessionHandle: testDSHSessionUUID,
			Workdir:             workdir,
			StartedAt:           start,
			CompletedAt:         &end,
		})
		if err != nil || got == nil || got.UsedTokens != 14099 || got.WindowTokens != 200000 {
			t.Fatalf("got=%+v err=%v", got, err)
		}
	})

	t.Run("empty DSH_HOME falls back to UserHomeDir/.dsh", func(t *testing.T) {
		home := t.TempDir()
		t.Setenv("DSH_HOME", "")
		t.Setenv("HOME", home)
		writeDSHCache(t, filepath.Join(home, ".dsh"), testDSHSessionUUID, validDSHCacheJSON(workdir, 14099, 200000), mod)

		got, err := driver.ReadContextUsage(t.Context(), spi.RunUsageQuery{
			RuntimeID:           "dsh",
			NativeSessionHandle: testDSHSessionUUID,
			Workdir:             workdir,
			StartedAt:           start,
			CompletedAt:         &end,
		})
		if err != nil || got == nil || got.UsedTokens != 14099 || got.WindowTokens != 200000 {
			t.Fatalf("got=%+v err=%v", got, err)
		}
	})

	t.Run("overflow pressureTokens above contextWindow preserved", func(t *testing.T) {
		dshHome := t.TempDir()
		t.Setenv("DSH_HOME", dshHome)
		writeDSHCache(t, dshHome, testDSHSessionUUID, validDSHCacheJSON(workdir, 210000, 200000), mod)

		got, err := driver.ReadContextUsage(t.Context(), spi.RunUsageQuery{
			RuntimeID:           "dsh",
			NativeSessionHandle: testDSHSessionUUID,
			Workdir:             workdir,
			StartedAt:           start,
		})
		if err != nil || got == nil || got.UsedTokens != 210000 || got.WindowTokens != 200000 {
			t.Fatalf("got=%+v err=%v", got, err)
		}
	})
}

func TestDSHContextUsageNonPresetSkipped(t *testing.T) {
	dshHome := t.TempDir()
	workdir := t.TempDir()
	t.Setenv("DSH_HOME", dshHome)
	mod := time.Now()
	writeDSHCache(t, dshHome, testDSHSessionUUID, validDSHCacheJSON(workdir, 14099, 200000), mod)

	for _, drv := range []*Driver{
		New(Spec{ID: "dsh", Source: "manifest"}),
		New(Spec{ID: "opencode", Source: "builtin"}),
	} {
		got, err := drv.ReadContextUsage(t.Context(), spi.RunUsageQuery{
			RuntimeID:           drv.ID(),
			NativeSessionHandle: testDSHSessionUUID,
			Workdir:             workdir,
			StartedAt:           mod.Add(-time.Second),
		})
		if err != nil || got != nil {
			t.Fatalf("driver %s/%s: got=%v err=%v", drv.ID(), drv.Source(), got, err)
		}
	}
}

func TestDSHContextUsageRejectsInvalidInputAndSchema(t *testing.T) {
	driver := dshBuiltinDriver()
	workdir := t.TempDir()
	siblingWorkdir := workdir + "-other"
	start := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)
	mod := start.Add(5 * time.Second)

	t.Run("bad UUIDs and relative DSH_HOME", func(t *testing.T) {
		dshHome := t.TempDir()
		t.Setenv("DSH_HOME", dshHome)
		writeDSHCache(t, dshHome, testDSHSessionUUID, validDSHCacheJSON(workdir, 14099, 200000), mod)
		for _, handle := range []string{
			"",
			"not-a-uuid",
			"../" + testDSHSessionUUID,
			"11111111-2222-4333-8444-555555555555 ",
			"11111111-2222-4333-8444-55555555555A",
			"{" + testDSHSessionUUID + "}",
		} {
			got, err := driver.ReadContextUsage(t.Context(), spi.RunUsageQuery{
				RuntimeID:           "dsh",
				NativeSessionHandle: handle,
				Workdir:             workdir,
				StartedAt:           start,
			})
			if err != nil || got != nil {
				t.Fatalf("handle %q: got=%v err=%v", handle, got, err)
			}
		}

		t.Setenv("DSH_HOME", "relative/dsh")
		if got, err := driver.ReadContextUsage(t.Context(), spi.RunUsageQuery{
			RuntimeID:           "dsh",
			NativeSessionHandle: testDSHSessionUUID,
			Workdir:             workdir,
			StartedAt:           start,
		}); err != nil || got != nil {
			t.Fatalf("relative DSH_HOME: got=%v err=%v", got, err)
		}
	})

	cases := []struct {
		name string
		body []byte
	}{
		{name: "empty file", body: nil},
		{name: "wrong version 6", body: bytes.Replace(validDSHCacheJSON(workdir, 14099, 200000), []byte(`"version": 7`), []byte(`"version": 6`), 1)},
		{name: "version float", body: bytes.Replace(validDSHCacheJSON(workdir, 14099, 200000), []byte(`"version": 7`), []byte(`"version": 7.0`), 1)},
		{name: "cwd mismatch", body: validDSHCacheJSON(siblingWorkdir, 14099, 200000)},
		{name: "cwd relative", body: validDSHCacheJSON("relative/dir", 14099, 200000)},
		{name: "wrong contextPressure ver", body: bytes.Replace(validDSHCacheJSON(workdir, 14099, 200000), []byte(`"ver": 5`), []byte(`"ver": 4`), 1)},
		{name: "missing contextPressure", body: []byte(fmt.Sprintf(`{"version":7,"record":{"identity":{"cwd":%q},"rows":{}}}`, workdir))},
		{name: "zero pressureTokens", body: validDSHCacheJSON(workdir, 0, 200000)},
		{name: "negative pressureTokens", body: validDSHCacheJSON(workdir, -10, 200000)},
		{name: "float pressureTokens", body: validDSHCacheJSON(workdir, 14099.5, 200000)},
		{name: "dot-zero pressureTokens", body: validDSHCacheJSON(workdir, "14099.0", 200000)},
		{name: "string pressureTokens", body: validDSHCacheJSON(workdir, `"14099"`, 200000)},
		{name: "null pressureTokens", body: validDSHCacheJSON(workdir, "null", 200000)},
		{name: "overflow pressureTokens", body: validDSHCacheJSON(workdir, "1000000001", 200000)},
		{name: "zero contextWindow", body: validDSHCacheJSON(workdir, 14099, 0)},
		{name: "negative contextWindow", body: validDSHCacheJSON(workdir, 14099, -200000)},
		{name: "huge contextWindow", body: validDSHCacheJSON(workdir, 14099, "999999999999999999999")},
		{name: "trailing garbage", body: append(validDSHCacheJSON(workdir, 14099, 200000), []byte(" {}")...)},
		{name: "oversized file", body: append(bytes.Repeat([]byte(" "), int(maxDSHProjCacheBytes)), validDSHCacheJSON(workdir, 14099, 200000)...)},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dshHome := t.TempDir()
			t.Setenv("DSH_HOME", dshHome)
			writeDSHCache(t, dshHome, testDSHSessionUUID, tc.body, mod)
			got, err := driver.ReadContextUsage(t.Context(), spi.RunUsageQuery{
				RuntimeID:           "dsh",
				NativeSessionHandle: testDSHSessionUUID,
				Workdir:             workdir,
				StartedAt:           start,
			})
			if err != nil || got != nil {
				t.Fatalf("got=%+v err=%v", got, err)
			}
		})
	}
}

func TestDSHContextUsageRejectsSymlinksAndNonRegular(t *testing.T) {
	driver := dshBuiltinDriver()
	workdir := t.TempDir()
	start := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)
	mod := start.Add(5 * time.Second)
	query := spi.RunUsageQuery{
		RuntimeID:           "dsh",
		NativeSessionHandle: testDSHSessionUUID,
		Workdir:             workdir,
		StartedAt:           start,
	}

	t.Run("symlink DSH_HOME", func(t *testing.T) {
		realHome := t.TempDir()
		writeDSHCache(t, realHome, testDSHSessionUUID, validDSHCacheJSON(workdir, 14099, 200000), mod)
		linkHome := filepath.Join(t.TempDir(), "dsh-link")
		if err := os.Symlink(realHome, linkHome); err != nil {
			t.Fatal(err)
		}
		t.Setenv("DSH_HOME", linkHome)
		if got, err := driver.ReadContextUsage(t.Context(), query); err != nil || got != nil {
			t.Fatalf("got=%+v err=%v", got, err)
		}
	})

	t.Run("symlink sessions dir", func(t *testing.T) {
		dshHome := t.TempDir()
		realSessions := t.TempDir()
		target := filepath.Join(realSessions, testDSHSessionUUID+".json")
		if err := os.WriteFile(target, validDSHCacheJSON(workdir, 14099, 200000), 0o600); err != nil {
			t.Fatal(err)
		}
		parent := filepath.Join(dshHome, "storages", "session_projcache")
		if err := os.MkdirAll(parent, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(realSessions, filepath.Join(parent, "sessions")); err != nil {
			t.Fatal(err)
		}
		t.Setenv("DSH_HOME", dshHome)
		if got, err := driver.ReadContextUsage(t.Context(), query); err != nil || got != nil {
			t.Fatalf("got=%+v err=%v", got, err)
		}
	})

	t.Run("symlink session json", func(t *testing.T) {
		dshHome := t.TempDir()
		dir := filepath.Join(dshHome, "storages", "session_projcache", "sessions")
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		outside := filepath.Join(t.TempDir(), "real.json")
		if err := os.WriteFile(outside, validDSHCacheJSON(workdir, 14099, 200000), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(outside, filepath.Join(dir, testDSHSessionUUID+".json")); err != nil {
			t.Fatal(err)
		}
		t.Setenv("DSH_HOME", dshHome)
		if got, err := driver.ReadContextUsage(t.Context(), query); err != nil || got != nil {
			t.Fatalf("got=%+v err=%v", got, err)
		}
	})

	t.Run("directory at session json path", func(t *testing.T) {
		dshHome := t.TempDir()
		dirPath := filepath.Join(dshHome, "storages", "session_projcache", "sessions", testDSHSessionUUID+".json")
		if err := os.MkdirAll(dirPath, 0o700); err != nil {
			t.Fatal(err)
		}
		t.Setenv("DSH_HOME", dshHome)
		if got, err := driver.ReadContextUsage(t.Context(), query); err != nil || got != nil {
			t.Fatalf("got=%+v err=%v", got, err)
		}
	})
}

func TestDSHContextUsageRunWindowAndContinuationBoundary(t *testing.T) {
	driver := dshBuiltinDriver()
	dshHome := t.TempDir()
	workdir := t.TempDir()
	t.Setenv("DSH_HOME", dshHome)

	t0 := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)
	t1 := t0.Add(10 * time.Second)
	t2 := t0.Add(12 * time.Second)
	t3 := t0.Add(15 * time.Second)

	writeDSHCache(t, dshHome, testDSHSessionUUID, validDSHCacheJSON(workdir, 22222, 200000), t3)

	// Missing StartedAt fails closed.
	if got, err := driver.ReadContextUsage(t.Context(), spi.RunUsageQuery{
		RuntimeID:           "dsh",
		NativeSessionHandle: testDSHSessionUUID,
		Workdir:             workdir,
	}); err != nil || got != nil {
		t.Fatalf("zero StartedAt should fail closed: got=%+v err=%v", got, err)
	}

	// Ended Run 1 must reject file modified after CompletedAt (resumed run or external continuation).
	if got, err := driver.ReadContextUsage(t.Context(), spi.RunUsageQuery{
		RuntimeID:           "dsh",
		NativeSessionHandle: testDSHSessionUUID,
		Workdir:             workdir,
		StartedAt:           t0,
		CompletedAt:         &t1,
	}); err != nil || got != nil {
		t.Fatalf("continuation leaked into ended run: got=%+v err=%v", got, err)
	}

	// Run 2 whose window covers t3 accepts the stats.
	got, err := driver.ReadContextUsage(t.Context(), spi.RunUsageQuery{
		RuntimeID:           "dsh",
		NativeSessionHandle: testDSHSessionUUID,
		Workdir:             workdir,
		StartedAt:           t2,
	})
	if err != nil || got == nil || got.UsedTokens != 22222 || got.WindowTokens != 200000 {
		t.Fatalf("run 2 should get stats: got=%+v err=%v", got, err)
	}

	// File older than Run 2's StartedAt must be rejected (stale from Run 1).
	writeDSHCache(t, dshHome, testDSHSessionUUID, validDSHCacheJSON(workdir, 14099, 200000), t0.Add(8*time.Second))
	if got, err := driver.ReadContextUsage(t.Context(), spi.RunUsageQuery{
		RuntimeID:           "dsh",
		NativeSessionHandle: testDSHSessionUUID,
		Workdir:             workdir,
		StartedAt:           t2,
	}); err != nil || got != nil {
		t.Fatalf("stale run 1 stats leaked into run 2: got=%+v err=%v", got, err)
	}

	// Run 1 whose window covers t0+8s accepts the stats.
	got, err = driver.ReadContextUsage(t.Context(), spi.RunUsageQuery{
		RuntimeID:           "dsh",
		NativeSessionHandle: testDSHSessionUUID,
		Workdir:             workdir,
		StartedAt:           t0,
		CompletedAt:         &t1,
	})
	if err != nil || got == nil || got.UsedTokens != 14099 || got.WindowTokens != 200000 {
		t.Fatalf("run 1 should get own stats: got=%+v err=%v", got, err)
	}
}
