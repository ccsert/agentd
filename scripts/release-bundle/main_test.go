package main

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"debug/buildinfo"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime/debug"
	"strings"
	"testing"
)

const (
	testVersion = "0.20.0-dev-SNAPSHOT-50ed7be"
	testCommit  = "0123456789abcdef0123456789abcdef01234567"
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func settings(platform target) *buildinfo.BuildInfo {
	return &buildinfo.BuildInfo{
		Path: "agentd.dev/agentd/cmd/agentd",
		Settings: []debug.BuildSetting{
			{Key: "GOOS", Value: platform.os},
			{Key: "GOARCH", Value: platform.arch},
			{Key: "CGO_ENABLED", Value: "0"},
			{Key: "vcs.revision", Value: testCommit},
			{Key: "vcs.modified", Value: "false"},
		},
	}
}

// Use tiny, distinct stand-ins for the five executables. The real parser is
// exercised separately without requiring five cross-compilers during tests.
func inspectFixture(r io.ReaderAt) (*buildinfo.BuildInfo, error) {
	b := make([]byte, 32)
	n, err := r.ReadAt(b, 0)
	if err != io.EOF {
		return nil, fmt.Errorf("expected a short fixture")
	}
	osName, arch, ok := strings.Cut(string(b[:n]), "_")
	if !ok {
		return nil, fmt.Errorf("missing fixture architecture")
	}
	return settings(target{osName, arch}), nil
}

type entry struct {
	name string
	data string
	mode os.FileMode
}

func files(platform target) []entry {
	binary := "agentd"
	if platform.os == "windows" {
		binary += ".exe"
	}
	return []entry{
		{"LICENSE", "license", 0644}, {"NOTICE", "notice", 0644},
		{"README.md", "readme", 0644}, {"VERSION", "0.20.0-dev", 0644},
		{binary, platform.os + "_" + platform.arch, 0755},
	}
}

func pack(t *testing.T, platform target, entries []entry) []byte {
	t.Helper()
	var b bytes.Buffer
	if platform.os == "windows" {
		zw := zip.NewWriter(&b)
		for _, file := range entries {
			h := &zip.FileHeader{Name: file.name, Method: zip.Store}
			h.SetMode(file.mode)
			w, err := zw.CreateHeader(h)
			must(t, err)
			_, err = io.WriteString(w, file.data)
			must(t, err)
		}
		must(t, zw.Close())
	} else {
		gz := gzip.NewWriter(&b)
		tw := tar.NewWriter(gz)
		for _, file := range entries {
			h := &tar.Header{Name: file.name, Mode: int64(file.mode.Perm()), Size: int64(len(file.data))}
			if file.mode&os.ModeSymlink != 0 {
				h.Typeflag, h.Linkname, h.Size = tar.TypeSymlink, "other", 0
			}
			must(t, tw.WriteHeader(h))
			if h.Size > 0 {
				_, err := io.WriteString(tw, file.data)
				must(t, err)
			}
		}
		must(t, tw.Close())
		must(t, gz.Close())
	}
	return b.Bytes()
}

func bundle(t *testing.T) (string, []string, string) {
	t.Helper()
	dir := t.TempDir()
	var manifest strings.Builder
	write := func(name string, data []byte) {
		must(t, os.WriteFile(filepath.Join(dir, name), data, 0600))
		fmt.Fprintf(&manifest, "%x  %s\n", sha256.Sum256(data), name)
	}
	for _, platform := range targets {
		name := platform.archive(testVersion)
		archive := pack(t, platform, files(platform))
		write(name, archive)
		write(name+".sbom.json", fmt.Appendf(nil, `{"spdxVersion":"SPDX-2.3","name":%q,"packages":[{"name":"agentd"},{"name":%q,"checksums":[{"algorithm":"SHA256","checksumValue":"%x"}]}]}`, name, name, sha256.Sum256(archive)))
	}
	raw := []byte(manifest.String())
	must(t, os.WriteFile(filepath.Join(dir, "checksums.txt"), raw, 0600))
	must(t, os.WriteFile(filepath.Join(dir, "metadata.json"), []byte("{}"), 0600))
	must(t, os.Mkdir(filepath.Join(dir, "agentd_linux_amd64_v1"), 0700))
	args := []string{"-dir", dir, "-version", testVersion, "-commit", testCommit}
	return dir, args, fmt.Sprintf("%x", sha256.Sum256(raw))
}

func TestVerifyBundle(t *testing.T) {
	dir, args, expected := bundle(t)
	for _, extra := range [][]string{nil, {"-manifest-sha256", expected}} {
		calls := 0
		got, err := verify(t.Context(), append(args, extra...), func(r io.ReaderAt) (*buildinfo.BuildInfo, error) {
			calls++
			return inspectFixture(r)
		})
		must(t, err)
		if got != expected || calls != 5 {
			t.Fatalf("digest = %q, inspected %d programs", got, calls)
		}
	}
	if _, err := verify(t.Context(), args, buildinfo.Read); err == nil || !strings.Contains(err.Error(), "Go build info") {
		t.Fatalf("non-Go program accepted or unexpected error: %v", err)
	}
	for _, extra := range [][]string{
		{"-manifest-sha256", ""}, {"-manifest-sha256="}, {"-manifest-sha256", "invalid"},
		{"-manifest-sha256", strings.Repeat("0", 64)}, {"-manifest-sha256", expected, "-manifest-sha256", expected},
		{"-commit", testCommit[:7]}, {"-commit", strings.Repeat("f", 40)}, {"-version", "v0.20.0"},
		{"-version", "0.20.0/../x"}, {"-version", "0.20.0"}, {"extra"},
	} {
		if got, err := verify(t.Context(), append(args, extra...), inspectFixture); err == nil || got != "" {
			t.Errorf("accepted %q, got %q", extra, got)
		}
	}
	// Reordering is valid in a newly prepared bundle, but it changes the
	// original manifest bytes pinned for subsequent jobs.
	path := filepath.Join(dir, "checksums.txt")
	raw, err := os.ReadFile(path)
	must(t, err)
	lines := strings.Split(string(raw), "\n")
	lines[0], lines[1] = lines[1], lines[0]
	must(t, os.WriteFile(path, []byte(strings.Join(lines, "\n")), 0600))
	if got, err := verify(t.Context(), args, inspectFixture); err != nil || got == expected {
		t.Fatalf("new digest %s: %v", got, err)
	}
	if _, err := verify(t.Context(), append(args, "-manifest-sha256", expected), inspectFixture); err == nil {
		t.Fatal("accepted changed manifest bytes")
	}
}

func TestInvalidManifest(t *testing.T) {
	dir, _, _ := bundle(t)
	raw, err := os.ReadFile(filepath.Join(dir, "checksums.txt"))
	must(t, err)
	original := string(raw)
	lines := strings.Split(original, "\n")
	for name, invalid := range map[string]string{
		"missing":   strings.Join(lines[1:], "\n"),
		"duplicate": strings.Replace(original, lines[1], lines[0], 1),
		"extra":     original + lines[0] + "\n",
		"blank":     original + "\n",
		"renamed":   strings.Replace(original, "_linux_arm64", "_linux_arm", 1),
		"other":     strings.Replace(original, "agentd_", "../agentd_", 1),
		"separator": strings.Replace(original, "  ", "\t", 1),
		"hash":      "z" + original[1:],
	} {
		if _, err := parseManifest([]byte(invalid), testVersion); err == nil {
			t.Errorf("accepted %s manifest", name)
		}
	}
}

func TestInvalidAssets(t *testing.T) {
	archive := targets[0].archive(testVersion)
	for _, name := range []string{archive, archive + ".sbom.json", "other.zip", "extra.tar.gz", "other.sbom.json"} {
		t.Run(name, func(t *testing.T) {
			dir, args, _ := bundle(t)
			must(t, os.WriteFile(filepath.Join(dir, name), []byte("changed"), 0600))
			if _, err := verify(t.Context(), args, inspectFixture); err == nil {
				t.Fatal("accepted changed or extra asset")
			}
		})
	}
	dir, args, _ := bundle(t)
	must(t, os.Remove(filepath.Join(dir, archive)))
	if _, err := verify(t.Context(), args, inspectFixture); err == nil {
		t.Fatal("accepted missing archive")
	}
	must(t, os.WriteFile(filepath.Join(dir, "checksums.txt"), make([]byte, maxManifest+1), 0600))
	if _, err := verify(t.Context(), args, inspectFixture); err == nil || !strings.Contains(err.Error(), "checksums.txt") {
		t.Fatalf("expected manifest size failure, got %v", err)
	}
}

func TestInvalidSBOM(t *testing.T) {
	digest := strings.Repeat("a", 64)
	subject := fmt.Sprintf(`{"name":"agentd.tar.gz","checksums":[{"algorithm":"SHA256","checksumValue":%q}]}`, digest)
	document := func(packages string) string {
		return fmt.Sprintf(`{"spdxVersion":"SPDX-2.3","name":"agentd.tar.gz","packages":[%s]}`, packages)
	}
	for _, bad := range []string{
		document(subject + "," + subject), document(subject + ",null"), document(`{"name":"agentd.tar.gz"}`),
		document(strings.Replace(subject, digest, strings.Repeat("0", 64), 1)), document(strings.Replace(subject, "SHA256", "SHA1", 1)),
		document(strings.Replace(subject, "agentd.tar.gz", "another.tar.gz", 1)),
		`not JSON`, `{}`, `{"spdxVersion":"CycloneDX","packages":[{}]}`,
		`{"spdxVersion":"SPDX-2.3","packages":[]}`, `{"spdxVersion":"SPDX-2.3","packages":[null]}`,
		`{"spdxVersion":"SPDX-2.3","name":"wrong","packages":[{}]}`,
	} {
		if err := checkSBOM([]byte(bad), "agentd.tar.gz", digest); err == nil {
			t.Errorf("accepted invalid SPDX %q", bad)
		}
	}
}

func TestInvalidMembers(t *testing.T) {
	for _, platform := range []target{{"linux", "amd64"}, {"windows", "amd64"}} {
		t.Run(platform.os, func(t *testing.T) {
			check := func(reason string, archive []byte) {
				t.Helper()
				if err := checkArchive(t.Context(), archive, platform, testCommit, inspectFixture); err == nil {
					t.Errorf("accepted %s", reason)
				}
			}
			entries := files(platform)
			check("missing binary", pack(t, platform, entries[:4]))
			check("missing license", pack(t, platform, entries[1:]))
			check("duplicate binary", pack(t, platform, append(entries, entries[4])))
			check("duplicate document", pack(t, platform, append(entries, entries[0])))
			check("extra file", pack(t, platform, append(entries, entry{"extra", "data", 0644})))
			entries[4].name = "subdir/" + entries[4].name
			check("nested binary", pack(t, platform, entries))
			entries = files(platform)
			entries[4].mode = os.ModeSymlink
			check("link", pack(t, platform, entries))
			entries = files(platform)
			entries[4].data = platform.os + "_arm64"
			check("wrong architecture", pack(t, platform, entries))
			valid := pack(t, platform, files(platform))
			if platform.os == "windows" {
				check("broken document CRC", bytes.Replace(valid, []byte("readme"), []byte("broken"), 1))
			} else {
				check("concatenated gzip", append(valid, valid...))
				valid[len(valid)-8] ^= 1
				check("bad gzip CRC", valid)
			}
		})
	}
}

func TestBuildIdentity(t *testing.T) {
	platform := target{"darwin", "arm64"}
	bad := settings(platform)
	bad.Path = "example.invalid/other"
	if checkBuild(bad, platform, testCommit) == nil {
		t.Fatal("accepted the wrong main package")
	}
	for i, s := range settings(platform).Settings {
		for _, kind := range []string{"missing", "wrong", "duplicate"} {
			bad := settings(platform)
			switch kind {
			case "missing":
				bad.Settings = append(bad.Settings[:i], bad.Settings[i+1:]...)
			case "wrong":
				bad.Settings[i].Value = "wrong"
			case "duplicate":
				bad.Settings = append(bad.Settings, s)
			}
			if checkBuild(bad, platform, testCommit) == nil {
				t.Errorf("accepted %s %s", kind, s.Key)
			}
		}
	}
}
