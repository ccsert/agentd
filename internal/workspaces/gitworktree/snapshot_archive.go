package gitworktree

import (
	"archive/tar"
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"agentd.dev/agentd/internal/spi"
)

const (
	snapshotManifestName = "manifest.json"
	snapshotBundleName   = "repo.bundle"
	snapshotManifestMax  = 16 << 10
	snapshotBundleMax    = 1 << 30
)

type snapshotArchiveManifest struct {
	Version         int    `json:"version"`
	WorkspaceDriver string `json:"workspace_driver"`
	BaseSHA         string `json:"base_sha"`
	HeadSHA         string `json:"head_sha"`
	WIPSHA          string `json:"wip_sha"`
	Branch          string `json:"branch"`
	ShadowGit       bool   `json:"shadow_git"`
	HasUncommitted  bool   `json:"has_uncommitted"`
	HeadRef         string `json:"head_ref"`
}

func (m snapshotArchiveManifest) toSPI() spi.SnapshotManifest {
	return spi.SnapshotManifest{
		WorkspaceDriver: m.WorkspaceDriver, BaseSHA: m.BaseSHA, HeadSHA: m.HeadSHA,
		Branch: m.Branch, ShadowGit: m.ShadowGit, HasUncommitted: m.HasUncommitted,
	}
}

func (m snapshotArchiveManifest) validate(driver string, supplied spi.SnapshotManifest) error {
	if m.Version != 1 || m.WorkspaceDriver != driver {
		return errors.New("unsupported workspace snapshot version or driver")
	}
	if !snapshotObjectID(m.HeadSHA) || len(m.BaseSHA) != len(m.HeadSHA) || !snapshotObjectID(m.BaseSHA) ||
		m.HasUncommitted != (m.WIPSHA != "") ||
		m.HasUncommitted && (len(m.WIPSHA) != len(m.HeadSHA) || !snapshotObjectID(m.WIPSHA)) {
		return errors.New("invalid workspace snapshot object IDs")
	}
	token, ok := strings.CutPrefix(strings.TrimSuffix(m.HeadRef, "/head"), snapshotRefs)
	if !ok || !strings.HasSuffix(m.HeadRef, "/head") || token == "" || len(token) > 64 {
		return errors.New("invalid workspace snapshot head ref")
	}
	for _, ch := range strings.ToLower(token) {
		if (ch < 'a' || ch > 'z') && (ch < '0' || ch > '9') {
			return errors.New("invalid workspace snapshot head ref")
		}
	}
	if supplied.WorkspaceDriver != "" && supplied.WorkspaceDriver != driver ||
		supplied.BaseSHA != "" && supplied.BaseSHA != m.BaseSHA ||
		supplied.Branch != "" && supplied.Branch != m.Branch ||
		supplied.HeadSHA != "" && (supplied.HeadSHA != m.HeadSHA ||
			supplied.ShadowGit != m.ShadowGit || supplied.HasUncommitted != m.HasUncommitted) {
		return errors.New("workspace snapshot manifest does not match inventory metadata")
	}
	return nil
}

func snapshotObjectID(sha string) bool {
	if (len(sha) != 40 && len(sha) != 64) || sha != strings.ToLower(sha) {
		return false
	}
	_, err := hex.DecodeString(sha)
	return err == nil
}

type snapshotReadFunc func([]byte) (int, error)

func (r snapshotReadFunc) Read(p []byte) (int, error) { return r(p) }

func snapshotReader(ctx context.Context, r io.Reader) io.Reader {
	return snapshotReadFunc(func(p []byte) (int, error) {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		return r.Read(p)
	})
}

func writeSnapshotArchive(ctx context.Context, w io.Writer, m snapshotArchiveManifest, bundle string) error {
	data, err := json.Marshal(m)
	if err != nil {
		return err
	}
	input, err := os.Open(bundle)
	if err != nil {
		return err
	}
	defer input.Close()
	info, err := input.Stat()
	if err != nil {
		return err
	}
	if len(data) > snapshotManifestMax || info.Size() > snapshotBundleMax {
		return errors.New("workspace snapshot exceeds archive limits")
	}
	gz := gzip.NewWriter(w)
	tw := tar.NewWriter(gz)
	err = writeSnapshotEntry(tw, snapshotManifestName, int64(len(data)), bytes.NewReader(data))
	if err == nil {
		err = writeSnapshotEntry(tw, snapshotBundleName, info.Size(), snapshotReader(ctx, input))
	}
	return errors.Join(err, tw.Close(), gz.Close())
}

func writeSnapshotEntry(tw *tar.Writer, name string, size int64, r io.Reader) error {
	if err := tw.WriteHeader(&tar.Header{Name: name, Mode: 0600, Size: size, Typeflag: tar.TypeReg, Format: tar.FormatUSTAR}); err != nil {
		return err
	}
	_, err := io.Copy(tw, r)
	return err
}

func readSnapshotArchive(ctx context.Context, r io.Reader, staging string) (snapshotArchiveManifest, error) {
	var m snapshotArchiveManifest
	// Bound the entire inflated stream as well as each entry. This also caps
	// the bytes tar.Reader can skip while parsing extension headers.
	input := bufio.NewReader(snapshotReader(ctx, r))
	gz, err := gzip.NewReader(input)
	if err != nil {
		return m, err
	}
	defer gz.Close()
	gz.Multistream(false)
	limit := &io.LimitedReader{R: gz, N: snapshotBundleMax + snapshotManifestMax + 4096}
	entry := &io.LimitedReader{R: limit}
	tr := tar.NewReader(entry)
	seen := make(map[string]bool, 2)
	for {
		// Only standard headers are supported. Limit any metadata that the
		// tar reader could consume while interpreting an extended header.
		entry.N = 8 << 10
		h, err := tr.Next()
		if entry.N == 0 {
			return m, errors.New("invalid extended snapshot archive header")
		}
		entry.N = limit.N
		if err == io.EOF {
			break
		}
		if err != nil {
			return m, err
		}
		if h.Format != tar.FormatUSTAR || h.Typeflag != tar.TypeReg || h.Linkname != "" || seen[h.Name] {
			return m, fmt.Errorf("invalid snapshot entry %q", h.Name)
		}
		seen[h.Name] = true
		switch h.Name {
		case snapshotManifestName:
			if h.Size <= 0 || h.Size > snapshotManifestMax {
				return m, errors.New("invalid snapshot manifest size")
			}
			data, err := io.ReadAll(tr)
			if err != nil {
				return m, err
			}
			if err := json.Unmarshal(data, &m); err != nil {
				return m, err
			}
		case snapshotBundleName:
			if h.Size <= 0 || h.Size > snapshotBundleMax {
				return m, errors.New("invalid snapshot bundle size")
			}
			if err := writeSnapshotFile(ctx, filepath.Join(staging, snapshotBundleName), tr); err != nil {
				return m, err
			}
		default:
			return m, fmt.Errorf("unexpected snapshot entry %q", h.Name)
		}
	}
	if !seen[snapshotManifestName] || !seen[snapshotBundleName] {
		return m, errors.New("snapshot must contain a manifest and bundle")
	}
	// Read through the gzip footer to verify the checksum and reject trailing data.
	if n, err := io.CopyN(io.Discard, limit, 1); n != 0 || err != io.EOF || limit.N == 0 {
		return m, errors.Join(errors.New("invalid snapshot archive ending"), err)
	}
	if _, err := input.Peek(1); err != io.EOF {
		return m, errors.Join(errors.New("unexpected data after snapshot archive"), err)
	}
	return m, nil
}

// Bundle ref names are in the uncompressed header outside the pack checksum.
// Rewriting only the random namespace keeps exported bytes stable across exports.
func normalizeSnapshotBundle(path, temporaryPrefix string, m snapshotArchiveManifest) error {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	prefix := strings.TrimSuffix(m.HeadRef, "head")
	if len(prefix) != len(temporaryPrefix) {
		return errors.New("invalid snapshot ref namespace length")
	}
	r := bufio.NewReader(f)
	var offset int64
	for range 6 {
		line, err := r.ReadSlice('\n')
		if err != nil {
			return err
		}
		if len(line) == 1 {
			_, err := verifySnapshotBundleHeader(path, m)
			return err
		}
		if i := bytes.Index(line, []byte(" "+temporaryPrefix)); i >= 0 {
			if _, err := f.WriteAt([]byte(prefix), offset+int64(i+1)); err != nil {
				return err
			}
		}
		offset += int64(len(line))
	}
	return errors.New("invalid snapshot bundle header")
}

func verifySnapshotBundleHeader(path string, m snapshotArchiveManifest) ([]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	r := bufio.NewReader(f)
	line, err := r.ReadSlice('\n')
	if err != nil || (string(line) != "# v2 git bundle\n" && string(line) != "# v3 git bundle\n") {
		return nil, errors.New("invalid snapshot bundle version")
	}
	if string(line) == "# v3 git bundle\n" {
		line, err = r.ReadSlice('\n')
		format := "@object-format=sha1\n"
		if len(m.HeadSHA) == 64 {
			format = "@object-format=sha256\n"
		}
		if err != nil || string(line) != format {
			return nil, errors.New("invalid snapshot bundle object format")
		}
	}
	prefix := strings.TrimSuffix(m.HeadRef, "head")
	expected := map[string]string{m.HeadRef: m.HeadSHA, prefix + "base": m.BaseSHA}
	if m.HasUncommitted {
		expected[prefix+"wip"] = m.WIPSHA
	}
	var refs []string
	for range len(expected) + 1 {
		line, err := r.ReadSlice('\n')
		if err != nil {
			return nil, err
		}
		if len(line) == 1 {
			if expected[m.HeadRef] != "" || expected[prefix+"wip"] != "" {
				return nil, errors.New("snapshot bundle is missing a required ref")
			}
			return refs, nil
		}
		sha, ref, ok := strings.Cut(strings.TrimSuffix(string(line), "\n"), " ")
		if !ok || expected[ref] == "" || expected[ref] != sha {
			return nil, errors.New("snapshot bundle contains an unexpected ref or prerequisite")
		}
		refs = append(refs, ref)
		delete(expected, ref)
	}
	return nil, errors.New("invalid snapshot bundle header length")
}
