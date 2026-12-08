package pluginmgr

import (
	"archive/tar"
	"archive/zip"
	"compress/gzip"
	"io"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"agentd.dev/agentd/internal/config"
)

const testPlugin = "agentd-driver-fixture"

func testConfig(t *testing.T) config.Config {
	t.Helper()
	root := t.TempDir()
	return config.Config{
		Profile: "first", PluginsDir: filepath.Join(root, "plugins"), DataDir: filepath.Join(root, "first"),
		HooksDir: filepath.Join(root, "hooks.d"), RuntimesDir: filepath.Join(root, "runtimes.d"),
	}
}

func writeFixture(t *testing.T, path, content string, mode os.FileMode) string {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), mode); err != nil {
		t.Fatal(err)
	}
	return path
}

func readFixture(t *testing.T, path string) string {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func manifestContent(version, extra string) string {
	return "apiVersion: agentd.dev/v1\nkind: PluginPackage\nmetadata:\n  name: " + testPlugin +
		"\n  kind: driver\n  version: " + version + "\n  platform: " + hostPlatform() + "\nspec:\n" + extra
}

func TestInstallBinaryUpgradeRollbackAndRemove(t *testing.T) {
	cfg := testConfig(t)
	target := filepath.Join(cfg.PluginsDir, testPlugin)
	writeFixture(t, target, "unmanaged", 0o755)
	configFile := writeFixture(t, filepath.Join(cfg.DataDir, "config.yaml"), "plugin_sha256_allowlist: {}\n", 0o600)
	cfg.PluginAllowlist = map[string]string{testPlugin: "fixture-expected"}
	expectedAllowlist := maps.Clone(cfg.PluginAllowlist)
	source := writeFixture(t, filepath.Join(t.TempDir(), testPlugin), "installed-v1", 0o644)
	manifest := writeFixture(t, filepath.Join(t.TempDir(), packageManifestName), manifestContent("1.0.0", "  binary: "+testPlugin+"\n"), 0o600)
	if _, err := Install(cfg, InstallRequest{Path: source, SHA256: strings.Repeat("1", 64), Enable: true}); err == nil {
		t.Fatal("mismatched SHA accepted")
	}
	if readFixture(t, target) != "unmanaged" {
		t.Fatal("failed install changed active binary")
	}
	first, err := Install(cfg, InstallRequest{Path: source, ManifestPath: manifest})
	if err != nil || first.Enabled || first.Version != "1.0.0" || first.PreviousVersion != "unmanaged" ||
		!strings.Contains(first.AllowlistSnippet, first.SHA256) {
		t.Fatalf("install: %+v, %v", first, err)
	}
	state, err := LoadState(cfg)
	if err != nil || IsEnabled(state, testPlugin) {
		t.Fatalf("install default state: %v, %v", state.Enabled, err)
	}
	if got := readFixture(t, target); got != "installed-v1" {
		t.Fatalf("unexpected active content %q", got)
	}
	back, err := Rollback(cfg, testPlugin)
	if err != nil || back.Enabled || back.Version != "unmanaged" || readFixture(t, target) != "unmanaged" {
		t.Fatalf("unmanaged rollback: %+v, %v", back, err)
	}

	writeFixture(t, source, "installed-v2", 0o644)
	writeFixture(t, manifest, manifestContent("2.0.0", "  binary: "+testPlugin+"\n"), 0o600)
	second, err := Install(cfg, InstallRequest{Path: source, ManifestPath: manifest, Enable: true})
	if err != nil || !second.Enabled || second.Version != "2.0.0" {
		t.Fatalf("enabled upgrade: %+v, %v", second, err)
	}
	reg, err := LoadRegistry(cfg)
	if err != nil {
		t.Fatal(err)
	}
	entry := reg.Plugins[testPlugin]
	if entry.Previous == nil {
		t.Fatal("missing rollback record")
	}
	writeFixture(t, entry.Previous.StorePath, "corrupted-backup", 0o755)
	if _, err := Rollback(cfg, testPlugin); err == nil || !strings.Contains(err.Error(), "SHA-256 mismatch") {
		t.Fatalf("corrupted backup rollback: %v", err)
	}
	if readFixture(t, target) != "installed-v2" {
		t.Fatal("corrupted backup replaced active binary")
	}
	if !maps.Equal(cfg.PluginAllowlist, expectedAllowlist) || readFixture(t, configFile) != "plugin_sha256_allowlist: {}\n" {
		t.Fatal("installer modified allowlist")
	}
	if runtime.GOOS != "windows" {
		for file, want := range map[string]os.FileMode{target: 0o755, entry.StorePath: 0o755, registryPath(cfg): 0o644, statePath(cfg): 0o600} {
			info, err := os.Stat(file)
			if err != nil || info.Mode().Perm() != want {
				t.Fatalf("incorrect permissions for %q: %v", file, err)
			}
		}
	}
	if err := RecordLastLoaded(cfg, testPlugin, CachedLoadRecord{PluginVersion: "fixture"}); err != nil {
		t.Fatal(err)
	}
	if err := Remove(cfg, testPlugin, true); err != nil {
		t.Fatal(err)
	}
	for _, file := range []string{target, entry.StorePath, entry.Previous.StorePath} {
		if _, err := os.Stat(file); !os.IsNotExist(err) {
			t.Fatalf("purged file still exists: %s, %v", file, err)
		}
	}
	reg, regErr := LoadRegistry(cfg)
	state, stateErr := LoadState(cfg)
	if regErr != nil || stateErr != nil || len(reg.Plugins) != 0 || len(state.Enabled) != 0 || len(state.LastLoaded) != 0 {
		t.Fatal("remove left registry or state entries")
	}
}

type fixtureEntry struct {
	name string
	data string
	mode os.FileMode
}

func fixtureArchive(t *testing.T, extension string, entries ...fixtureEntry) string {
	t.Helper()
	filename := filepath.Join(t.TempDir(), "package"+extension)
	f, err := os.Create(filename)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if extension == ".zip" {
		w := zip.NewWriter(f)
		for _, entry := range entries {
			header := &zip.FileHeader{Name: entry.name, Method: zip.Deflate}
			header.SetMode(entry.mode)
			dst, err := w.CreateHeader(header)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := io.WriteString(dst, entry.data); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
	} else {
		gz := gzip.NewWriter(f)
		w := tar.NewWriter(gz)
		for _, entry := range entries {
			header := &tar.Header{Name: entry.name, Mode: int64(entry.mode.Perm()), Size: int64(len(entry.data)), Typeflag: tar.TypeReg}
			if entry.mode&os.ModeSymlink != 0 {
				header.Typeflag, header.Linkname, header.Size = tar.TypeSymlink, entry.data, 0
			}
			if err := w.WriteHeader(header); err != nil {
				t.Fatal(err)
			}
			if header.Typeflag == tar.TypeReg {
				if _, err := io.WriteString(w, entry.data); err != nil {
					t.Fatal(err)
				}
			}
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		if err := gz.Close(); err != nil {
			t.Fatal(err)
		}
	}
	return filename
}

func TestInstallOfflineArchives(t *testing.T) {
	for _, ext := range []string{".tar.gz", ".tgz", ".zip"} {
		t.Run(ext, func(t *testing.T) {
			cfg := testConfig(t)
			manifest := manifestContent("3.0", "  binary: bin/engine\n")
			archive := fixtureArchive(t, ext,
				fixtureEntry{"package/plugin-manifest.yaml", manifest, 0o644},
				fixtureEntry{"package/bin/engine", "archive binary", 0o644},
				fixtureEntry{"package/" + testPlugin, "other binary", 0o755})
			got, err := Install(cfg, InstallRequest{Path: archive, Enable: true})
			if err != nil || got.Name != testPlugin || got.Version != "3.0" || !got.Enabled {
				t.Fatalf("archive install: %+v, %v", got, err)
			}
			if readFixture(t, filepath.Join(cfg.PluginsDir, testPlugin)) != "archive binary" {
				t.Fatal("did not install declared archive member")
			}
		})
	}
}

func TestRejectUnsafeArchives(t *testing.T) {
	for _, ext := range []string{".tar.gz", ".zip"} {
		for _, entry := range []fixtureEntry{
			{"../escape", "payload", 0o644},
			{"sub/../escape", "payload", 0o644},
			{"/escape", "payload", 0o644},
			{"C:/escape", "payload", 0o644},
			{"link", "../elsewhere", 0o777 | os.ModeSymlink},
			{"nested.zip", "payload", 0o644},
			{"agentd-hook-second", "different candidate", 0o755},
		} {
			t.Run(ext+"/"+entry.name, func(t *testing.T) {
				cfg := testConfig(t)
				file := fixtureArchive(t, ext, fixtureEntry{testPlugin, "candidate", 0o755}, entry)
				if _, err := Install(cfg, InstallRequest{Path: file}); err == nil {
					t.Fatal("unsafe archive accepted")
				}
				if _, err := os.Stat(filepath.Join(cfg.PluginsDir, testPlugin)); !os.IsNotExist(err) {
					t.Fatalf("invalid archive changed the active installation: %v", err)
				}
			})
		}
	}
}

func TestInstallAndRollbackUseScratchStaging(t *testing.T) {
	cfg := testConfig(t)
	cfg.ScratchDir = filepath.Join(cfg.DataDir, "private")
	root := filepath.Join(cfg.ScratchDir, "staging")
	source := filepath.Join(t.TempDir(), testPlugin)
	for _, content := range []string{"v1", "v2"} {
		writeFixture(t, source, content, 0o644)
		if _, err := Install(cfg, InstallRequest{Path: source}); err != nil {
			t.Fatal(err)
		}
		entries, err := os.ReadDir(root)
		if err != nil || len(entries) != 0 {
			t.Fatalf("install staging contents = %v, %v", entries, err)
		}
	}
	// Force staging setup to fail without touching the registry or the active binary.
	if err := os.Remove(root); err != nil {
		t.Fatal(err)
	}
	writeFixture(t, root, "not a directory", 0o600)
	if _, err := Rollback(cfg, testPlugin); err == nil {
		t.Fatal("rollback bypassed the configured scratch directory")
	}
	if got := readFixture(t, filepath.Join(cfg.PluginsDir, testPlugin)); got != "v2" {
		t.Fatalf("failed rollback replaced active binary: %q", got)
	}
	if err := os.Remove(root); err != nil {
		t.Fatal(err)
	}
	if _, err := Rollback(cfg, testPlugin); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(root)
	if err != nil || len(entries) != 0 {
		t.Fatalf("rollback staging contents = %v, %v", entries, err)
	}
	info, err := os.Stat(root)
	if err != nil || runtime.GOOS != "windows" && info.Mode().Perm() != 0700 {
		t.Fatalf("staging permissions = %v, %v", info, err)
	}
}
