// Package localfs implements artifact storage under a private filesystem root.
package localfs

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode"

	"agentd.dev/agentd/internal/spi"
)

const (
	driverName = "localfs"
	uriPrefix  = driverName + "://"
	metaSuffix = ".meta.json"
	tempPrefix = ".agentd-artifact-"
)

var _ spi.ArtifactStore = (*Store)(nil)

type Store struct {
	rootDir string
	mu      sync.RWMutex // Serialize publication and deletion with reads of the object and sidecar.
}

func New(rootDir string) *Store { return &Store{rootDir: rootDir} }
func (*Store) Name() string     { return driverName }

func (s *Store) Put(ctx context.Context, key string, input io.Reader, meta spi.ArtifactMeta) (spi.ArtifactRef, error) {
	if err := validateKey(key); err != nil {
		return spi.ArtifactRef{}, err
	}
	if err := ctx.Err(); err != nil {
		return spi.ArtifactRef{}, err
	}
	dir, name, err := s.openParent(key, true)
	if err != nil {
		return spi.ArtifactRef{}, err
	}
	defer dir.Close()

	// Stage in the destination directory so renames stay on the same filesystem.
	temp, tempName, err := createTemp(dir)
	if err != nil {
		return spi.ArtifactRef{}, err
	}
	defer dir.Remove(tempName)
	hash := sha256.New()
	size, err := io.Copy(io.MultiWriter(temp, hash), readerFunc(func(p []byte) (int, error) {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		return input.Read(p)
	}))
	if err != nil {
		temp.Close()
		return spi.ArtifactRef{}, fmt.Errorf("copy artifact: %w", err)
	}
	digest := fmt.Sprintf("%x", hash.Sum(nil))
	if meta.SHA256 != "" && !strings.EqualFold(meta.SHA256, digest) {
		temp.Close()
		return spi.ArtifactRef{}, errors.New("artifact SHA-256 mismatch")
	}

	if err := errors.Join(temp.Sync(), temp.Close()); err != nil {
		return spi.ArtifactRef{}, fmt.Errorf("sync artifact: %w", err)
	}
	info, err := statRegular(dir, tempName)
	if err != nil {
		return spi.ArtifactRef{}, fmt.Errorf("inspect staged artifact: %w", err)
	}
	meta.SHA256, meta.SizeBytes = digest, size
	entry := artifactVersion{Meta: meta, CreatedAt: time.Now().UTC(), ModifiedAt: info.ModTime().UTC()}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return spi.ArtifactRef{}, err
	}
	if err := publish(dir, name, tempName, entry); err != nil {
		return spi.ArtifactRef{}, err
	}
	return entry.ref(key), nil
}

func (s *Store) Get(ctx context.Context, ref spi.ArtifactRef) (io.ReadCloser, spi.ArtifactMeta, error) {
	key, err := keyFromRef(ref)
	if err != nil {
		return nil, spi.ArtifactMeta{}, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return nil, spi.ArtifactMeta{}, err
	}
	dir, name, err := s.openParent(key, false)
	if err != nil {
		return nil, spi.ArtifactMeta{}, err
	}
	defer dir.Close()
	file, entry, err := openArtifact(dir, name)
	if err != nil {
		return nil, spi.ArtifactMeta{}, err
	}
	if ref.SHA256 != "" && !strings.EqualFold(ref.SHA256, entry.Meta.SHA256) {
		file.Close()
		return nil, spi.ArtifactMeta{}, errors.New("artifact SHA-256 differs from reference")
	}
	return file, entry.Meta, nil
}

func (s *Store) Delete(ctx context.Context, ref spi.ArtifactRef) error {
	key, err := keyFromRef(ref)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	dir, name, err := s.openParent(key, false)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer dir.Close()
	for _, file := range []string{name, name + metaSuffix} {
		if _, err := statRegular(dir, file); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
	}
	if err := removeIfPresent(dir, name); err != nil {
		return err
	}
	return removeIfPresent(dir, name+metaSuffix)
}

// List returns objects whose keys start with prefix, ordered by key.
func (s *Store) List(ctx context.Context, prefix string) ([]spi.ArtifactRef, error) {
	if prefix != "" {
		if err := validateKey(strings.TrimSuffix(prefix, "/")); err != nil {
			return nil, err
		}
	}
	results := []spi.ArtifactRef{}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	root, err := s.openRoot(false)
	if errors.Is(err, fs.ErrNotExist) {
		return results, nil
	}
	if err != nil {
		return nil, err
	}
	defer root.Close()
	err = fs.WalkDir(root.FS(), ".", func(key string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil || key == "." {
			return walkErr
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if !strings.HasPrefix(key, prefix) && !strings.HasPrefix(prefix, key+"/") {
			if entry.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		if entry.Type()&os.ModeSymlink != 0 {
			return fmt.Errorf("artifact path %q is a symbolic link", key)
		}
		if entry.IsDir() || !strings.HasPrefix(key, prefix) || reservedSegment(entry.Name()) {
			return nil
		}
		if err := validateKey(key); err != nil {
			return err
		}
		dir, name, err := openParent(root, key, false)
		if err != nil {
			return err
		}
		defer dir.Close()
		file, version, err := openArtifact(dir, name)
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		results = append(results, version.ref(key))
		return file.Close()
	})
	if err != nil {
		return nil, err
	}
	slices.SortFunc(results, func(a, b spi.ArtifactRef) int { return strings.Compare(a.Key, b.Key) })
	return results, nil
}

func (s *Store) openParent(key string, create bool) (*os.Root, string, error) {
	root, err := s.openRoot(create)
	if err != nil {
		return nil, "", err
	}
	defer root.Close()
	return openParent(root, key, create)
}

func openParent(root *os.Root, key string, create bool) (*os.Root, string, error) {
	parent, err := root.OpenRoot(".")
	if err != nil {
		return nil, "", err
	}
	dir, name := path.Split(key)
	for part := range strings.SplitSeq(strings.TrimSuffix(dir, "/"), "/") {
		if part == "" {
			break
		}
		if create {
			if err := parent.Mkdir(part, 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
				parent.Close()
				return nil, "", err
			}
		}
		next, err := openDirectory(parent, part)
		parent.Close()
		if err != nil {
			return nil, "", err
		}
		parent = next
	}
	return parent, name, nil
}

func (s *Store) openRoot(create bool) (*os.Root, error) {
	if s.rootDir == "" {
		return nil, errors.New("artifact root is required")
	}
	rootDir := filepath.Clean(s.rootDir)
	if create {
		if err := os.MkdirAll(rootDir, 0o700); err != nil {
			return nil, err
		}
	}
	return openDirectory(nil, rootDir)
}

func openDirectory(parent *os.Root, name string) (*os.Root, error) {
	lstat, open := os.Lstat, os.OpenRoot
	if parent != nil {
		lstat, open = parent.Lstat, parent.OpenRoot
	}
	before, err := lstat(name)
	if err != nil {
		return nil, err
	}
	if !before.IsDir() {
		return nil, fmt.Errorf("artifact path %q must be a directory without symbolic links", name)
	}
	dir, err := open(name)
	if err != nil {
		return nil, err
	}
	after, err := dir.Stat(".")
	if err != nil || !os.SameFile(before, after) {
		dir.Close()
		return nil, fmt.Errorf("artifact directory %q changed while opening", name)
	}
	return dir, nil
}

func validateKey(key string) error {
	if key == "." || !fs.ValidPath(key) || strings.ContainsAny(key, "\\:<>\"|?*") || strings.ContainsFunc(key, unicode.IsControl) || !filepath.IsLocal(filepath.FromSlash(key)) {
		return fmt.Errorf("invalid artifact key %q", key)
	}
	for part := range strings.SplitSeq(key, "/") {
		if reservedSegment(part) || strings.HasSuffix(part, ".") || strings.HasSuffix(part, " ") {
			return fmt.Errorf("invalid artifact key segment %q", part)
		}
	}
	return nil
}

func reservedSegment(part string) bool {
	part = strings.ToLower(part)
	return strings.HasSuffix(part, metaSuffix) || strings.HasPrefix(part, tempPrefix)
}

func keyFromRef(ref spi.ArtifactRef) (string, error) {
	if ref.Driver != "" && ref.Driver != driverName {
		return "", fmt.Errorf("incompatible artifact driver %q", ref.Driver)
	}
	key := ref.Key
	if key == "" {
		var ok bool
		key, ok = strings.CutPrefix(ref.URI, uriPrefix)
		if !ok {
			return "", errors.New("invalid local artifact URI")
		}
	}
	if err := validateKey(key); err != nil {
		return "", err
	}
	return key, nil
}

func removeIfPresent(dir *os.Root, name string) error {
	err := dir.Remove(name)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	return err
}

type readerFunc func([]byte) (int, error)

func (f readerFunc) Read(p []byte) (int, error) { return f(p) }
