package main

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"compress/gzip"
	"context"
	"debug/buildinfo"
	"fmt"
	"io"
)

const (
	maxBinary = 128 << 20
	maxDoc    = 4 << 20
	// Include room for headers and padding, including hidden PAX records.
	maxTar = maxBinary + 4*maxDoc + (1 << 20)
)

// Read to EOF so a ZIP checksum error after the last byte cannot be lost.
// Callers check the declared length against the limit for the file type.
func readExact(r io.Reader, size int64) ([]byte, error) {
	data := make([]byte, size)
	if _, err := io.ReadFull(r, data); err != nil {
		return nil, err
	}
	if n, err := io.CopyN(io.Discard, r, 1); err != io.EOF || n != 0 {
		if err != nil {
			return nil, err
		}
		return nil, fmt.Errorf("data exceeds declared size")
	}
	return data, nil
}

func checkArchive(ctx context.Context, data []byte, platform target, commit string, inspect readBuildInfo) error {
	binary := "agentd"
	if platform.os == "windows" {
		binary += ".exe"
	}
	remaining := map[string]uint64{
		"LICENSE": maxDoc, "NOTICE": maxDoc, "README.md": maxDoc, "VERSION": maxDoc, binary: maxBinary,
	}
	consume := func(name string, size uint64, r io.Reader) error {
		limit, ok := remaining[name]
		if !ok {
			return fmt.Errorf("unexpected or duplicate member %q", name)
		}
		delete(remaining, name)
		if size == 0 || size > limit {
			return fmt.Errorf("invalid size for %q: %d", name, size)
		}
		content, err := readExact(r, int64(size))
		if err != nil {
			return fmt.Errorf("read %q: %w", name, err)
		}
		if name != binary {
			return nil
		}
		info, err := inspect(bytes.NewReader(content))
		if err != nil {
			return fmt.Errorf("read Go build info from %s: %w", name, err)
		}
		return checkBuild(info, platform, commit)
	}
	read := readTar
	if platform.os == "windows" {
		read = readZip
	}
	if err := read(ctx, data, consume); err != nil {
		return err
	}
	for name := range remaining {
		return fmt.Errorf("missing member %q", name)
	}
	return nil
}

type readMember func(name string, size uint64, r io.Reader) error

func readTar(ctx context.Context, data []byte, consume readMember) error {
	src := bytes.NewReader(data)
	gz, err := gzip.NewReader(src)
	if err != nil {
		return fmt.Errorf("open gzip: %w", err)
	}
	defer gz.Close()
	gz.Multistream(false)
	body := &io.LimitedReader{R: gz, N: maxTar + 1}
	tr := tar.NewReader(body)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		h, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return fmt.Errorf("read tar: %w", err)
		}
		if h.Typeflag != tar.TypeReg || h.Linkname != "" {
			return fmt.Errorf("non-regular tar member %q", h.Name)
		}
		if err := consume(h.Name, uint64(h.Size), tr); err != nil {
			return err
		}
	}
	// tar.Reader can stop before the gzip trailer. Consume padding, check
	// the gzip CRC, and reject concatenated archives or hidden trailing data.
	padding, err := io.ReadAll(io.LimitReader(body, (64<<10)+1))
	if err != nil {
		return fmt.Errorf("read gzip trailer: %w", err)
	}
	if body.N == 0 || len(padding) > 64<<10 || len(bytes.Trim(padding, "\x00")) != 0 || src.Len() != 0 {
		return fmt.Errorf("oversized tar or unexpected trailing data")
	}
	return nil
}

func readZip(ctx context.Context, data []byte, consume readMember) error {
	zr, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return fmt.Errorf("open ZIP: %w", err)
	}
	for _, f := range zr.File {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !f.Mode().IsRegular() {
			return fmt.Errorf("non-regular ZIP member %q", f.Name)
		}
		r, err := f.Open()
		if err != nil {
			return fmt.Errorf("open %q: %w", f.Name, err)
		}
		err = consume(f.Name, f.UncompressedSize64, r)
		closeErr := r.Close()
		if err != nil {
			return err
		}
		if closeErr != nil {
			return fmt.Errorf("close %q: %w", f.Name, closeErr)
		}
	}
	return nil
}

func checkBuild(info *buildinfo.BuildInfo, platform target, commit string) error {
	if info.Path != "agentd.dev/agentd/cmd/agentd" {
		return fmt.Errorf("unexpected Go main package %q", info.Path)
	}
	required := map[string]string{
		"GOOS": platform.os, "GOARCH": platform.arch, "CGO_ENABLED": "0",
		"vcs.revision": commit, "vcs.modified": "false",
	}
	seen := make(map[string]bool, len(required))
	for _, setting := range info.Settings {
		if want, ok := required[setting.Key]; ok {
			if seen[setting.Key] || setting.Value != want {
				return fmt.Errorf("expected one %s=%q in Go build info, got %q", setting.Key, want, setting.Value)
			}
			seen[setting.Key] = true
		}
	}
	for key := range required {
		if !seen[key] {
			return fmt.Errorf("missing Go build setting %s", key)
		}
	}
	return nil
}
