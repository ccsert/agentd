package localfs

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
)

func TestStoreRoundTrip(t *testing.T) {
	root := filepath.Join(t.TempDir(), "artifacts")
	s := New(root)
	ctx := t.Context()
	if refs, err := s.List(ctx, ""); err != nil || len(refs) != 0 {
		t.Fatalf("list on missing root = %v, %v", refs, err)
	}
	meta := spi.ArtifactMeta{
		ContentType: "application/gzip", SizeBytes: 999, SHA256: strings.ToUpper(sha("bundle")),
		Metadata: map[string]string{"test": "value"},
	}
	key := "snapshot/nested/bundle"
	ref := put(t, s, key, "bundle", meta)
	if s.Name() != "localfs" || ref.Driver != s.Name() || ref.Key != key || ref.URI != "localfs://"+key ||
		ref.SizeBytes != 6 || ref.SHA256 != sha("bundle") || ref.CreatedAt.IsZero() {
		t.Fatalf("ref = %+v", ref)
	}
	meta.SizeBytes, meta.SHA256 = ref.SizeBytes, ref.SHA256
	if got := assertRead(t, s, spi.ArtifactRef{URI: ref.URI}, "bundle"); !reflect.DeepEqual(got, meta) {
		t.Fatalf("metadata = %+v, want %+v", got, meta)
	}
	for _, name := range []string{key, key + metaSuffix} {
		info, err := os.Stat(filepath.Join(root, filepath.FromSlash(name)))
		if err != nil || !info.Mode().IsRegular() || runtime.GOOS != "windows" && info.Mode().Perm() != 0o600 {
			t.Fatalf("file %s = %v, %v", name, info, err)
		}
	}
	for range 2 {
		if err := s.Delete(ctx, ref); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err := s.Get(ctx, ref); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("get after delete = %v", err)
	}
	if entries, err := os.ReadDir(filepath.Join(root, "snapshot", "nested")); err != nil || len(entries) != 0 {
		t.Fatalf("files after delete = %v, %v", entries, err)
	}
}

func TestStoreRejectsUnsafeKeys(t *testing.T) {
	s := New(t.TempDir())
	ctx := t.Context()
	for _, key := range []string{"", ".", "..", "../escape", "dir/../escape", "dir/./file", "/absolute",
		"dir//file", "dir/", "a\\b", "C:/file", "null\x00byte", "object.meta.json", "file.META.JSON",
		".agentd-artifact-reserved/x", "segment./file", "trailing space /file"} {
		t.Run(key, func(t *testing.T) {
			if _, err := s.Put(ctx, key, strings.NewReader("bad"), spi.ArtifactMeta{}); err == nil {
				t.Fatal("put accepted invalid key")
			}
			ref := spi.ArtifactRef{URI: "localfs://" + key}
			if _, _, err := s.Get(ctx, ref); err == nil {
				t.Fatal("get accepted invalid URI")
			}
			if err := s.Delete(ctx, ref); err == nil {
				t.Fatal("delete accepted invalid URI")
			}
		})
	}
	if _, err := s.List(ctx, "../"); err == nil {
		t.Fatal("list accepted traversal")
	}
	if _, _, err := s.Get(ctx, spi.ArtifactRef{URI: "file://object"}); err == nil {
		t.Fatal("get accepted incompatible URI scheme")
	}
}

func TestStoreRejectsSymlinks(t *testing.T) {
	outside := t.TempDir()
	root := t.TempDir()
	s := New(root)
	ctx := t.Context()
	outsideFile := filepath.Join(outside, "object")
	if err := os.WriteFile(outsideFile, []byte("outside"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(root, "escape")); err != nil {
		if runtime.GOOS == "windows" {
			t.Skipf("symlinks unavailable: %v", err)
		}
		t.Fatal(err)
	}
	realDir := filepath.Join(root, "real")
	if err := os.Mkdir(realDir, 0o700); err != nil {
		t.Fatal(err)
	}
	for name, target := range map[string]string{"file-link": outsideFile, "sidecar-link.meta.json": outsideFile, "internal-link": "real"} {
		if err := os.Symlink(target, filepath.Join(root, name)); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(root, "sidecar-link"), []byte("untrusted"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"escape/object", "file-link", "sidecar-link", "internal-link/object"} {
		if _, err := s.Put(ctx, key, strings.NewReader("bad"), spi.ArtifactMeta{}); err == nil {
			t.Errorf("put accepted symlink at %q", key)
		}
		ref := spi.ArtifactRef{Key: key}
		if _, _, err := s.Get(ctx, ref); err == nil {
			t.Errorf("get accepted symlink at %q", key)
		}
		if err := s.Delete(ctx, ref); err == nil {
			t.Errorf("delete accepted symlink at %q", key)
		}
		if _, err := s.List(ctx, key); err == nil {
			t.Errorf("list accepted symlink at %q", key)
		}
	}
	if _, err := New(filepath.Join(root, "escape")).Put(ctx, "new", strings.NewReader("bad"), spi.ArtifactMeta{}); err == nil {
		t.Fatal("put accepted a symlink as the storage root")
	}
	if data, err := os.ReadFile(outsideFile); err != nil || string(data) != "outside" {
		t.Fatalf("outside content = %q, %v", data, err)
	}
}

func TestStoreChecksumFailureAndCanceledWritePreserveObject(t *testing.T) {
	root := t.TempDir()
	s := New(root)
	ref := put(t, s, "key", "old", spi.ArtifactMeta{})
	if _, err := s.Put(t.Context(), "key", strings.NewReader("new"), spi.ArtifactMeta{SHA256: ref.SHA256}); err == nil {
		t.Fatal("accepted mismatched SHA-256")
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	source := readerFunc(func(buf []byte) (int, error) {
		cancel()
		return copy(buf, "partial"), nil
	})
	if _, err := s.Put(ctx, "key", source, spi.ArtifactMeta{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled write = %v", err)
	}
	assertRead(t, s, ref, "old")
	if entries, err := os.ReadDir(root); err != nil || len(entries) != 2 {
		t.Fatalf("files after failed writes = %v, %v", entries, err)
	}
}

func TestStoreInterruptedPublishPreservesObject(t *testing.T) {
	s := New(t.TempDir())
	ref := put(t, s, "key", "old", spi.ArtifactMeta{ContentType: "original"})
	dir, key, err := s.openParent(ref.Key, false)
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()
	info, err := dir.Stat(key)
	if err != nil {
		t.Fatal(err)
	}
	// Force matching size and mtime to exercise recovery on coarse filesystems.
	version := artifactVersion{
		Meta:      spi.ArtifactMeta{SHA256: sha("new"), SizeBytes: 3, ContentType: "new"},
		CreatedAt: time.Now(), ModifiedAt: info.ModTime(),
	}
	if err := publish(dir, key, "missing-staged-payload", version); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("interrupted publish = %v", err)
	}
	if meta := assertRead(t, s, ref, "old"); meta.ContentType != "original" {
		t.Fatalf("interrupted publish metadata = %+v", meta)
	}
	ref = put(t, s, "key", "next", spi.ArtifactMeta{})
	assertRead(t, s, ref, "next")
}

func TestStoreList(t *testing.T) {
	s := New(t.TempDir())
	keys := []string{"snap/b", "snap/nested/a", "snap/a", "snap-extra", "other/a"}
	for _, key := range keys {
		put(t, s, key, key, spi.ArtifactMeta{})
	}
	for prefix, want := range map[string][]string{
		"":            {"other/a", "snap-extra", "snap/a", "snap/b", "snap/nested/a"},
		"snap/":       {"snap/a", "snap/b", "snap/nested/a"},
		"snap/n":      {"snap/nested/a"},
		"miss/":       {},
		"snap-extra/": {},
	} {
		refs, err := s.List(t.Context(), prefix)
		if err != nil {
			t.Fatal(err)
		}
		got := []string{}
		for _, ref := range refs {
			got = append(got, ref.Key)
			if ref.SHA256 != sha(ref.Key) || ref.SizeBytes != int64(len(ref.Key)) || ref.URI != "localfs://"+ref.Key {
				t.Errorf("invalid listed reference: %+v", ref)
			}
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("List(%q) = %v, want %v", prefix, got, want)
		}
	}
}

func TestStoreConcurrentPutGetDelete(t *testing.T) {
	s := New(t.TempDir())
	ctx := t.Context()
	ref := spi.ArtifactRef{Key: "snapshot/key"}
	var workers sync.WaitGroup
	for writer := range 4 {
		workers.Go(func() {
			for i := range 12 {
				content := fmt.Sprintf("content-%d-%d", writer, i)
				if _, err := s.Put(ctx, ref.Key, strings.NewReader(content), spi.ArtifactMeta{ContentType: content}); err != nil {
					t.Errorf("put = %v", err)
				}
			}
		})
	}
	for range 3 {
		workers.Go(func() {
			for range 45 {
				r, meta, err := s.Get(ctx, ref)
				if errors.Is(err, fs.ErrNotExist) {
					continue
				}
				if err != nil {
					t.Errorf("get = %v", err)
					continue
				}
				bytes, err := io.ReadAll(r)
				r.Close()
				if err != nil || meta.SHA256 != sha(string(bytes)) || meta.ContentType != string(bytes) {
					t.Errorf("read inconsistent metadata = %+v, payload = %q, err = %v", meta, bytes, err)
				}
			}
		})
	}
	workers.Go(func() {
		for range 25 {
			if err := s.Delete(ctx, ref); err != nil {
				t.Errorf("delete = %v", err)
			}
		}
	})
	workers.Wait()
	ref = put(t, s, ref.Key, "final", spi.ArtifactMeta{})
	assertRead(t, s, ref, "final")
}

func assertRead(t *testing.T, s *Store, ref spi.ArtifactRef, want string) spi.ArtifactMeta {
	t.Helper()
	r, meta, err := s.Get(t.Context(), ref)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	data, err := io.ReadAll(r)
	if err != nil || string(data) != want {
		t.Fatalf("payload = %q, %v, want %q", data, err, want)
	}
	return meta
}

func put(t *testing.T, s *Store, key, content string, meta spi.ArtifactMeta) spi.ArtifactRef {
	t.Helper()
	ref, err := s.Put(t.Context(), key, strings.NewReader(content), meta)
	if err != nil {
		t.Fatal(err)
	}
	return ref
}

func sha(s string) string { return fmt.Sprintf("%x", sha256.Sum256([]byte(s))) }
