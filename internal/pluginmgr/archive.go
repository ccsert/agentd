package pluginmgr

import (
	"archive/tar"
	"archive/zip"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
)

const (
	maxPluginBytes    = 256 << 20
	maxPackageEntries = 1024
)

type archiveEntry struct {
	name string
	file string
}

type archiveStaging struct {
	dir       string
	files     []archiveEntry
	seen      map[string]bool
	remaining int64
}

func archiveFormat(name string) string {
	lower := strings.ToLower(name)
	switch {
	case strings.HasSuffix(lower, ".tar.gz"), strings.HasSuffix(lower, ".tgz"):
		return "tar"
	case strings.HasSuffix(lower, ".zip"):
		return "zip"
	default:
		return ""
	}
}

func scanArchive(file *os.File, format, dir string) ([]archiveEntry, error) {
	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if info.Size() > maxPluginBytes {
		return nil, errors.New("plugin package exceeds size limit")
	}
	staging := archiveStaging{dir: dir, seen: make(map[string]bool), remaining: maxPluginBytes}
	if format == "zip" {
		err = staging.scanZip(file, info.Size())
	} else {
		err = staging.scanTar(file)
	}
	return staging.files, err
}

func (s *archiveStaging) scanZip(file *os.File, size int64) error {
	z, err := zip.NewReader(file, size)
	if err != nil {
		return err
	}
	if len(z.File) > maxPackageEntries {
		return errors.New("too many plugin package entries")
	}
	for _, entry := range z.File {
		if err := s.addEntry(entry.Name, entry.Mode(), int64(entry.UncompressedSize64), entry.Open); err != nil {
			return err
		}
	}
	return nil
}

func (s *archiveStaging) scanTar(file *os.File) error {
	gz, err := gzip.NewReader(file)
	if err != nil {
		return err
	}
	defer gz.Close()
	bounded := &io.LimitedReader{R: gz, N: maxPluginBytes + 4<<20}
	reader := tar.NewReader(bounded)
	for {
		hdr, err := reader.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		if hdr.Typeflag != tar.TypeReg && hdr.Typeflag != tar.TypeDir {
			return errors.New("plugin package entries must be regular files or directories")
		}
		if err := s.addEntry(hdr.Name, hdr.FileInfo().Mode(), hdr.Size, func() (io.ReadCloser, error) {
			return io.NopCloser(reader), nil
		}); err != nil {
			return err
		}
	}
	// Read through the gzip checksum and enforce the same limit on trailing data.
	if _, err := io.Copy(io.Discard, bounded); err != nil {
		return err
	}
	if bounded.N == 0 {
		return errors.New("plugin package exceeds decompressed size limit")
	}
	return nil
}

func (s *archiveStaging) addEntry(name string, mode os.FileMode, size int64, open func() (io.ReadCloser, error)) error {
	name, err := archivePath(name)
	if err != nil {
		return err
	}
	key := strings.ToLower(name)
	if s.seen[key] || len(s.seen) >= maxPackageEntries {
		return errors.New("duplicate or excessive plugin package entries")
	}
	s.seen[key] = true
	if mode.IsDir() && mode.Type() == os.ModeDir && size == 0 {
		return nil
	}
	if name == "." || !mode.IsRegular() {
		return errors.New("plugin package entries must be regular files or directories")
	}
	lower := strings.ToLower(name)
	if archiveFormat(lower) != "" || strings.HasSuffix(lower, ".tar") || strings.HasSuffix(lower, ".gz") {
		return errors.New("nested plugin archives are not accepted")
	}
	if size < 0 || size > s.remaining {
		return errors.New("plugin package exceeds expanded size limit")
	}
	src, err := open()
	if err != nil {
		return err
	}
	defer src.Close()
	// Flat private staging: no archive entry determines a filesystem path.
	target := filepath.Join(s.dir, fmt.Sprintf("entry-%d", len(s.files)))
	f, err := os.OpenFile(target, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	n, copyErr := io.Copy(f, io.LimitReader(src, size+1))
	if err := errors.Join(copyErr, f.Close()); err != nil {
		return err
	}
	if n != size {
		return errors.New("plugin archive entry size mismatch")
	}
	s.remaining -= n
	s.files = append(s.files, archiveEntry{name: name, file: target})
	return nil
}

func archivePath(name string) (string, error) {
	name = strings.TrimSuffix(name, "/")
	if name == "" || path.IsAbs(name) || strings.ContainsAny(name, "\\:\x00") {
		return "", errors.New("unsafe plugin archive path")
	}
	for part := range strings.SplitSeq(name, "/") {
		if part == ".." || part == "" {
			return "", errors.New("unsafe plugin archive path")
		}
	}
	return path.Clean(name), nil
}

func selectArchiveBinary(files []archiveEntry, manifest PackageManifest, manifestDir string) (archiveEntry, error) {
	selected := manifest.Spec.Binary
	if selected != "" {
		safe, err := archivePath(selected)
		if err != nil {
			return archiveEntry{}, err
		}
		selected = path.Join(manifestDir, safe)
	}
	var found archiveEntry
	for _, entry := range files {
		if selected != "" && selected != entry.name || selected == "" && !pluginName.MatchString(path.Base(entry.name)) {
			continue
		}
		if found.name != "" {
			return archiveEntry{}, errors.New("multiple plugin binaries; specify spec.binary")
		}
		found = entry
	}
	if found.name == "" || path.Base(found.name) == packageManifestName {
		return archiveEntry{}, errors.New("plugin binary is missing from archive")
	}
	return found, nil
}
