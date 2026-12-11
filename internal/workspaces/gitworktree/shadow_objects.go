package gitworktree

import (
	"compress/zlib"
	"context"
	"crypto/rand"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"

	"golang.org/x/sync/errgroup"
)

func readShadowFile(ctx context.Context, root *os.Root, path string) ([]byte, fs.FileInfo, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	f, err := root.Open(filepath.FromSlash(path))
	if err != nil {
		return nil, nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, nil, err
	}
	if !info.Mode().IsRegular() || info.Size() > shadowFileLimit {
		return nil, nil, fmt.Errorf("invalid or oversized shadow snapshot file %q", path)
	}
	data, err := io.ReadAll(io.LimitReader(f, shadowFileLimit+1))
	if len(data) > shadowFileLimit {
		return nil, nil, fmt.Errorf("oversized shadow snapshot file %q", path)
	}
	return data, info, err
}

type shadowObjects struct {
	root       *os.Root
	digest     hash.Hash
	compressor *zlib.Writer
	scheduled  map[string]struct{}
}

func openShadowObjects(ctx context.Context, repo string) (*shadowObjects, error) {
	format, err := revParse(ctx, repo, "--show-object-format")
	if err != nil {
		return nil, err
	}
	digest := sha1.New()
	switch format {
	case "sha1":
	case "sha256":
		// Existing shadow repositories may have inherited GIT_DEFAULT_HASH.
		digest = sha256.New()
	default:
		return nil, fmt.Errorf("unsupported shadow object format %q", format)
	}
	root, err := os.OpenRoot(filepath.Join(repo, "objects"))
	if err != nil {
		return nil, err
	}
	compressor, err := zlib.NewWriterLevel(io.Discard, zlib.BestSpeed)
	if err != nil {
		root.Close()
		return nil, err
	}
	return &shadowObjects{root: root, digest: digest, compressor: compressor, scheduled: make(map[string]struct{})}, nil
}

func (o *shadowObjects) writeBlob(ctx context.Context, writes *errgroup.Group, data []byte) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	var buf [32]byte
	header := append(strconv.AppendInt(append(buf[:0], "blob "...), int64(len(data)), 10), 0)
	o.digest.Reset()
	if _, err := o.digest.Write(header); err != nil {
		return "", err
	}
	if _, err := o.digest.Write(data); err != nil {
		return "", err
	}
	var sum [sha256.Size]byte
	oid := hex.EncodeToString(o.digest.Sum(sum[:0]))
	if _, ok := o.scheduled[oid]; ok {
		return oid, nil
	}
	dir := oid[:2]
	object := filepath.Join(dir, oid[2:])
	if info, err := o.root.Lstat(object); err == nil {
		if !info.Mode().IsRegular() {
			return "", fmt.Errorf("invalid shadow object %q", oid)
		}
		return oid, nil
	} else if !errors.Is(err, fs.ErrNotExist) {
		return "", err
	}
	if err := o.root.MkdirAll(dir, 0700); err != nil {
		return "", err
	}
	temp := filepath.Join(dir, "tmp_obj_"+rand.Text())
	f, err := o.root.OpenFile(temp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return "", err
	}
	o.compressor.Reset(f)
	_, headerErr := o.compressor.Write(header)
	_, dataErr := o.compressor.Write(data)
	if err := errors.Join(headerErr, dataErr, o.compressor.Close()); err != nil {
		return "", errors.Join(err, f.Close(), o.root.Remove(temp))
	}
	// Let several file flushes overlap. The snapshot joins every write
	// before creating the index, and each object is published only once.
	o.scheduled[oid] = struct{}{}
	writes.Go(func() error {
		if err := errors.Join(syncLooseObject(f), f.Close()); err != nil {
			return fmt.Errorf("sync shadow object %q: %w", oid, errors.Join(err, o.root.Remove(temp)))
		}
		if err := o.root.Rename(temp, object); err != nil {
			return errors.Join(err, o.root.Remove(temp))
		}
		return nil
	})
	return oid, nil
}
