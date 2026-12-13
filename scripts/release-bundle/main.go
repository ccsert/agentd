// Command release-bundle verifies the exact files passed between release jobs.
// On success its sole stdout line pins the original bytes of checksums.txt.
package main

import (
	"context"
	"crypto/sha256"
	"debug/buildinfo"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

const (
	maxManifest = 16 << 10
	maxSBOM     = 8 << 20
	maxArchive  = 128 << 20
)

type target struct{ os, arch string }

var targets = [...]target{
	{"darwin", "amd64"}, {"darwin", "arm64"},
	{"linux", "amd64"}, {"linux", "arm64"},
	{"windows", "amd64"},
}

func (t target) archive(version string) string {
	ext := ".tar.gz"
	if t.os == "windows" {
		ext = ".zip"
	}
	return "agentd_" + version + "_" + t.os + "_" + t.arch + ext
}

var (
	versionRE = regexp.MustCompile(`^0\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-[0-9A-Za-z-]+(\.[0-9A-Za-z-]+)*)?$`)
	commitRE  = regexp.MustCompile(`^[0-9a-f]{40}$`)
	digestRE  = regexp.MustCompile(`^[0-9a-f]{64}$`)
	spdxRE    = regexp.MustCompile(`^SPDX-[0-9]+\.[0-9]+$`)
)

func main() {
	digest, err := verify(context.Background(), os.Args[1:], buildinfo.Read)
	if err != nil {
		fmt.Fprintln(os.Stderr, "release-bundle:", err)
		os.Exit(1)
	}
	fmt.Println(digest)
}

type readBuildInfo func(io.ReaderAt) (*buildinfo.BuildInfo, error)

func verify(ctx context.Context, args []string, inspect readBuildInfo) (string, error) {
	flags := flag.NewFlagSet("release-bundle", flag.ContinueOnError)
	dir := flags.String("dir", "", "directory containing checksums.txt and all release files")
	version := flags.String("version", "", "archive version without v, including any snapshot suffix")
	commit := flags.String("commit", "", "full Git commit ID")
	var pinned string
	flags.Func("manifest-sha256", "expected SHA-256 of checksums.txt from the prepare job", func(value string) error {
		if pinned != "" || !digestRE.MatchString(value) {
			return fmt.Errorf("expected a single lowercase SHA-256 digest")
		}
		pinned = value
		return nil
	})
	if err := flags.Parse(args); err != nil {
		return "", err
	}
	if flags.NArg() != 0 || *dir == "" || len(*version) > 128 || !versionRE.MatchString(*version) || !commitRE.MatchString(*commit) {
		return "", fmt.Errorf("expected -dir DIR -version 0.x.y -commit FULL_SHA [-manifest-sha256 SHA256]")
	}

	raw, err := load(ctx, *dir, "checksums.txt", maxManifest, pinned)
	if err != nil {
		return "", err
	}
	hashes, err := parseManifest(raw, *version)
	if err != nil {
		return "", err
	}
	if err := checkAssets(ctx, *dir, hashes); err != nil {
		return "", err
	}
	for _, platform := range targets {
		name := platform.archive(*version)
		sbom := name + ".sbom.json"
		doc, err := load(ctx, *dir, sbom, maxSBOM, hashes[sbom])
		if err != nil {
			return "", err
		}
		if err := checkSBOM(doc, name, hashes[name]); err != nil {
			return "", fmt.Errorf("%s: %w", sbom, err)
		}
		archive, err := load(ctx, *dir, name, maxArchive, hashes[name])
		if err != nil {
			return "", err
		}
		if err := checkArchive(ctx, archive, platform, *commit, inspect); err != nil {
			return "", fmt.Errorf("%s: %w", name, err)
		}
	}
	return fmt.Sprintf("%x", sha256.Sum256(raw)), nil
}

func parseManifest(raw []byte, version string) (map[string]string, error) {
	lines := strings.Split(strings.TrimSuffix(string(raw), "\n"), "\n")
	if len(lines) != 2*len(targets) {
		return nil, fmt.Errorf("checksums.txt: expected %d entries, got %d", 2*len(targets), len(lines))
	}
	hashes := make(map[string]string, len(lines))
	for _, platform := range targets {
		name := platform.archive(version)
		hashes[name], hashes[name+".sbom.json"] = "", ""
	}
	for i, line := range lines {
		digest, name, ok := strings.Cut(line, "  ")
		if !ok || !digestRE.MatchString(digest) {
			return nil, fmt.Errorf("checksums.txt line %d: invalid SHA-256 entry", i+1)
		}
		if prev, known := hashes[name]; !known || prev != "" {
			return nil, fmt.Errorf("checksums.txt line %d: unexpected or duplicate file %q", i+1, name)
		}
		hashes[name] = digest
	}
	return hashes, nil
}

// GoReleaser leaves build directories and metadata beside the distributable
// files. Reject any extra archive or SBOM that a workflow glob could publish.
func checkAssets(ctx context.Context, dir string, hashes map[string]string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		files, err := d.ReadDir(64)
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		for _, f := range files {
			name := f.Name()
			if hashes[name] == "" && (strings.HasSuffix(name, ".tar.gz") || strings.HasSuffix(name, ".zip") || strings.HasSuffix(name, ".sbom.json")) {
				return fmt.Errorf("unlisted release asset %q", name)
			}
		}
	}
}

// Hash and inspect the same bounded bytes. Never follow an asset symlink.
func load(ctx context.Context, dir, name string, limit int64, digest string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	path := filepath.Join(dir, name)
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() <= 0 || info.Size() > limit {
		return nil, fmt.Errorf("%s: expected a regular file of 1 to %d bytes", name, limit)
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	opened, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !os.SameFile(info, opened) {
		return nil, fmt.Errorf("%s changed while opening", name)
	}
	data, err := readExact(f, info.Size())
	if err != nil {
		return nil, fmt.Errorf("%s: %w", name, err)
	}
	if digest != "" && fmt.Sprintf("%x", sha256.Sum256(data)) != digest {
		return nil, fmt.Errorf("%s: SHA-256 mismatch", name)
	}
	return data, nil
}

// Syft emits the archive as a package alongside its dependencies. Check
// that subject as well as the digest of the SPDX document itself.
func checkSBOM(data []byte, archive, digest string) error {
	var doc struct {
		Version  string `json:"spdxVersion"`
		Name     string `json:"name"`
		Packages []struct {
			Name      string `json:"name"`
			Checksums []struct {
				Algorithm string `json:"algorithm"`
				Value     string `json:"checksumValue"`
			} `json:"checksums"`
		} `json:"packages"`
	}
	if err := json.Unmarshal(data, &doc); err != nil {
		return fmt.Errorf("parse SPDX: %w", err)
	}
	if !spdxRE.MatchString(doc.Version) || doc.Name != archive {
		return fmt.Errorf("expected an SPDX document for %s", archive)
	}
	var subjects, hashes int
	for _, pkg := range doc.Packages {
		if pkg.Name == "" {
			return fmt.Errorf("SPDX package name missing")
		}
		if pkg.Name != archive {
			continue
		}
		subjects++
		for _, sum := range pkg.Checksums {
			if sum.Algorithm != "SHA256" {
				continue
			}
			if sum.Value != digest {
				return fmt.Errorf("SPDX archive digest mismatch for %s", archive)
			}
			hashes++
		}
	}
	if subjects != 1 || hashes != 1 {
		return fmt.Errorf("expected one archive subject with a SHA256 checksum for %s", archive)
	}
	return nil
}
