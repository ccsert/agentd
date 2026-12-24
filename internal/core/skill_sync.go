package core

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
)

func registerSkillTransferSecrets(r *Redactor, skills []*pb.SkillSpec) {
	for _, skill := range skills {
		target := skill.GetBundleTransfer()
		registerTransferSecrets(r, target)
		r.registerKnownSecret(target.GetDownloadUrl())
		r.registerKnownSecret(target.GetUploadUrl())
	}
}

func stripSkillTransfers(skills []*pb.SkillSpec) {
	for _, skill := range skills {
		if skill != nil {
			skill.BundleTransfer = nil
		}
	}
}

func specWithProjectedSkills(spec *pb.RunSpec) *pb.RunSpec {
	for _, skill := range spec.GetSkills() {
		if skill.GetBundleTransfer() != nil {
			spec = proto.CloneOf(spec)
			stripSkillTransfers(spec.GetSkills())
			return spec
		}
	}
	return spec
}

// skillSyncer verifies and caches remote skill bundles before materializing them.
type skillSyncer struct {
	scratchDir   string
	artifactsDir string
	allowedHosts []string

	rootsMu      sync.RWMutex
	allowedRoots []string
	cacheMu      sync.Mutex
	cacheLocks   map[string]*skillCacheLock
}

func (k *Kernel) WithAllowedSkillRoots(roots ...string) *Kernel {
	k.storage.skills.rootsMu.Lock()
	defer k.storage.skills.rootsMu.Unlock()
	k.storage.skills.allowedRoots = append([]string(nil), roots...)
	return k
}

func (s *skillSyncer) skillCacheRoot() string {
	base := s.artifactsDir
	if base == "" {
		base = s.scratchDir
	}
	if base == "" {
		return ""
	}
	return filepath.Join(base, "skill-cache")
}

func (s *skillSyncer) materializeRunSkills(ctx context.Context, skills []*pb.SkillSpec, guard *pb.PolicyGuardrails, r *Redactor) (*spi.MaterializedSkills, []string, error) {
	return s.materializeRunSkillsIn(ctx, skills, "", guard, r)
}

func (s *skillSyncer) materializeRunSkillsIn(ctx context.Context, skills []*pb.SkillSpec, outputDir string, guard *pb.PolicyGuardrails, r *Redactor) (*spi.MaterializedSkills, []string, error) {
	if len(skills) == 0 {
		return nil, nil, nil
	}
	s.rootsMu.RLock()
	roots := slices.Clone(s.allowedRoots)
	s.rootsMu.RUnlock()
	opts := spi.SkillMaterializeOptions{
		ScratchRoot: s.scratchDir, OutputDir: outputDir, AllowedRoots: roots, SourceDirs: make(map[string]string), SourceKinds: make(map[string]string),
	}
	var cachePaths []string
	for _, skill := range skills {
		target := skill.GetBundleTransfer()
		if target.GetDownloadUrl() == "" && target.GetExpectedSha256() == "" {
			continue
		}
		dir, kind, err := s.syncSkillBundle(ctx, target, guard, r)
		if err != nil {
			return nil, nil, err
		}
		opts.SourceDirs[skill.GetName()], opts.SourceKinds[skill.GetName()] = dir, kind
		cachePaths = append(cachePaths, dir)
	}
	materialized, err := spi.MaterializeSkillsWithOptions(skills, opts)
	return materialized, cachePaths, err
}

type skillCacheLock struct {
	token chan struct{}
	users int
}

func (s *skillSyncer) lockSkillCache(ctx context.Context, digest string) (func(), error) {
	s.cacheMu.Lock()
	if s.cacheLocks == nil {
		s.cacheLocks = make(map[string]*skillCacheLock)
	}
	lock := s.cacheLocks[digest]
	if lock == nil {
		lock = &skillCacheLock{token: make(chan struct{}, 1)}
		s.cacheLocks[digest] = lock
	}
	lock.users++
	s.cacheMu.Unlock()
	releaseRef := func() {
		s.cacheMu.Lock()
		defer s.cacheMu.Unlock()
		lock.users--
		if lock.users == 0 {
			delete(s.cacheLocks, digest)
		}
	}
	select {
	case lock.token <- struct{}{}:
		return func() {
			<-lock.token
			releaseRef()
		}, nil
	case <-ctx.Done():
		releaseRef()
		return nil, ctx.Err()
	}
}

func (s *skillSyncer) syncSkillBundle(ctx context.Context, target *pb.ArtifactTransferTarget, guard *pb.PolicyGuardrails, r *Redactor) (string, string, error) {
	digest := strings.ToLower(target.GetExpectedSha256())
	if !validSnapshotSHA(digest) {
		return "", "", policyRejected("skill bundle requires a valid expected_sha256")
	}
	var req *http.Request
	if raw := target.GetDownloadUrl(); raw != "" {
		var err error
		req, err = transferRequest(ctx, http.MethodGet, raw, target, s.allowedHosts, guard, r, nil)
		if err != nil {
			return "", "", err
		}
	}
	dir := s.skillCacheRoot()
	if dir == "" {
		return "", "", unsupportedSessionOption("skill bundle cache is unavailable")
	}
	unlock, err := s.lockSkillCache(ctx, digest)
	if err != nil {
		return "", "", err
	}
	defer unlock()
	if err := ctx.Err(); err != nil {
		return "", "", err
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", "", err
	}
	if err := privateScratchDir(dir); err != nil {
		return "", "", err
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return "", "", err
	}
	defer root.Close()
	path := filepath.Join(dir, digest)
	if completeSkillCache(root, digest) {
		now := time.Now()
		if err := root.Chtimes(digest, now, now); err != nil {
			return "", "", err
		}
		return path, "remote_bundle_cached", nil
	}
	if req == nil {
		return "", "", errors.New("verified skill bundle is unavailable in the local cache")
	}
	archive, err := downloadSkillBundle(req, digest, target.GetMaxBytes())
	if err != nil {
		return "", "", err
	}
	if err := installSkillBundle(ctx, root, dir, digest, archive); err != nil {
		return "", "", err
	}
	return path, "remote_bundle", nil
}

// SKILL.md doubles as the completion marker. It only appears under the digest
// name after validation and an atomic rename of the private staging directory.
func completeSkillCache(root *os.Root, name string) bool {
	info, err := root.Lstat(name)
	if err != nil || !info.IsDir() {
		return false
	}
	marker, err := root.Lstat(filepath.Join(name, "SKILL.md"))
	return err == nil && marker.Mode().IsRegular()
}

func downloadSkillBundle(req *http.Request, digest string, limit int64) ([]byte, error) {
	maxBytes := int64(spi.MaxSkillBytes)
	if limit > 0 {
		maxBytes = min(maxBytes, limit)
	}
	res, err := sendArtifactRequest(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	if res.ContentLength > maxBytes {
		return nil, errors.New("skill bundle download exceeds size limit")
	}
	data, err := io.ReadAll(io.LimitReader(snapshotReader(req.Context(), res.Body), maxBytes+1))
	if err != nil {
		if canceled := req.Context().Err(); canceled != nil {
			return nil, canceled
		}
		// net/http body errors can contain response data.
		return nil, errors.New("could not read skill bundle download")
	}
	if int64(len(data)) > maxBytes {
		return nil, errors.New("skill bundle download exceeds size limit")
	}
	sum := sha256.Sum256(data)
	if hex.EncodeToString(sum[:]) != digest {
		return nil, policyRejected("skill bundle SHA-256 mismatch")
	}
	return data, nil
}

func installSkillBundle(ctx context.Context, cache *os.Root, dir, digest string, archive []byte) error {
	temp, err := os.MkdirTemp(dir, ".incoming-")
	if err != nil {
		return err
	}
	name := filepath.Base(temp)
	defer cache.RemoveAll(name)
	root, err := cache.OpenRoot(name)
	if err != nil {
		return err
	}
	err = extractSkillBundle(ctx, root, archive)
	if err := errors.Join(err, root.Close()); err != nil {
		return err
	}
	if !completeSkillCache(cache, name) {
		return errors.New("skill bundle requires a regular SKILL.md file")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// An incomplete directory left by an earlier process can be replaced once
	// the new copy has been verified. RemoveAll never follows symlinks.
	if err := cache.RemoveAll(digest); err != nil {
		return err
	}
	return cache.Rename(name, digest)
}

type skillExtractor struct {
	root      *os.Root
	remaining int64
	dirs      map[string]struct{}
	files     int
	headers   int
}

func extractSkillBundle(ctx context.Context, root *os.Root, data []byte) error {
	extractor := skillExtractor{root: root, remaining: spi.MaxSkillBytes, dirs: make(map[string]struct{})}
	switch {
	case bytes.HasPrefix(data, []byte{0x1f, 0x8b}):
		return extractor.extractTar(ctx, data)
	case bytes.HasPrefix(data, []byte{'P', 'K'}):
		return extractor.extractZip(ctx, data)
	default:
		return errors.New("skill bundle must be tar.gz or zip")
	}
}

func (e *skillExtractor) extractTar(ctx context.Context, data []byte) error {
	gz, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return errors.New("invalid gzip skill bundle")
	}
	defer gz.Close()
	// Bound archive metadata and padding as well as extracted file contents.
	const maxTarBytes = spi.MaxSkillBytes + (2 << 20)
	stream := &io.LimitedReader{R: snapshotReader(ctx, gz), N: maxTarBytes}
	tr := tar.NewReader(stream)
	for {
		h, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return checkSkillTarPadding(stream)
		}
		if err != nil {
			return errors.New("invalid tar skill bundle")
		}
		if h.Typeflag != tar.TypeReg && h.Typeflag != tar.TypeDir {
			return errors.New("skill bundle contains an unsupported entry type")
		}
		if err := e.writeEntry(ctx, h.Name, h.Typeflag == tar.TypeDir, h.Mode&0o100 != 0, h.Size, func() (io.ReadCloser, error) {
			return io.NopCloser(tr), nil
		}); err != nil {
			return err
		}
	}
}

func checkSkillTarPadding(stream *io.LimitedReader) error {
	var buf [8192]byte
	for {
		n, err := stream.Read(buf[:])
		if len(bytes.Trim(buf[:n], "\x00")) != 0 || stream.N == 0 {
			return errors.New("invalid or oversized tar skill bundle trailer")
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return errors.New("invalid tar skill bundle trailer")
		}
	}
}

func (e *skillExtractor) extractZip(ctx context.Context, data []byte) error {
	zr, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return errors.New("invalid zip skill bundle")
	}
	if len(zr.File) > spi.MaxSkillEntries {
		return errors.New("skill bundle exceeds entry limit")
	}
	for _, f := range zr.File {
		mode := f.Mode()
		if !mode.IsRegular() && !mode.IsDir() {
			return errors.New("skill bundle contains an unsupported entry type")
		}
		if f.UncompressedSize64 > uint64(e.remaining) {
			return errors.New("skill bundle exceeds uncompressed size limit")
		}
		if err := e.writeEntry(ctx, f.Name, mode.IsDir(), mode.Perm()&0o100 != 0, int64(f.UncompressedSize64), f.Open); err != nil {
			return err
		}
	}
	return nil
}

func (e *skillExtractor) writeEntry(ctx context.Context, name string, directory, executable bool, size int64, open func() (io.ReadCloser, error)) error {
	e.headers++
	if e.headers > spi.MaxSkillEntries {
		return errors.New("skill bundle exceeds entry limit")
	}
	if directory && (name == "." || name == "./") && size == 0 {
		return nil
	}
	path, err := spi.ValidateSkillRelativePath(strings.TrimSuffix(name, "/"))
	if err != nil || slices.Contains(strings.Split(name, "/"), "..") {
		return policyRejected("skill bundle contains an invalid relative path")
	}
	if size < 0 || size > e.remaining || (directory && size != 0) {
		return errors.New("skill bundle exceeds uncompressed size limit or has invalid entry size")
	}
	parent := filepath.Dir(path)
	if directory {
		parent = path
	} else {
		e.files++
	}
	for part := parent; part != "."; part = filepath.Dir(part) {
		e.dirs[part] = struct{}{}
	}
	if e.files+len(e.dirs) > spi.MaxSkillEntries {
		return errors.New("skill bundle exceeds entry limit")
	}
	if err := e.root.MkdirAll(parent, 0o700); err != nil {
		return err
	}
	if directory {
		return ctx.Err()
	}
	e.remaining -= size
	input, err := open()
	if err != nil {
		return errors.New("could not open skill bundle entry")
	}
	defer input.Close()
	mode := fs.FileMode(0o600)
	if executable {
		mode = 0o700
	}
	output, err := e.root.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, mode)
	if err != nil {
		return err
	}
	n, copyErr := io.Copy(output, io.LimitReader(snapshotReader(ctx, input), size+1))
	closeErr := output.Close()
	if copyErr != nil || n != size {
		return errors.New("invalid or oversized skill bundle entry")
	}
	return closeErr
}
