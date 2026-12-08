package spi

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

// ValidateSkillRelativePath checks a relative POSIX path inside a skill package.
func ValidateSkillRelativePath(rel string) (string, error) {
	if rel == "" || strings.ContainsRune(rel, 0) || strings.ContainsRune(rel, '\\') {
		return "", fmt.Errorf("invalid skill file path %q", rel)
	}
	if strings.HasPrefix(rel, "/") {
		return "", fmt.Errorf("skill file path %q must be relative", rel)
	}
	cleaned := path.Clean(rel)
	if cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, "../") || strings.Contains(cleaned, "/../") {
		return "", fmt.Errorf("skill file path %q escapes skill root", rel)
	}
	localized, err := filepath.Localize(cleaned)
	if err != nil {
		return "", fmt.Errorf("skill file path %q is not local: %w", rel, err)
	}
	return localized, nil
}

// Receipts converts materialized skills into wire SkillReceipt summaries.
func (m *MaterializedSkills) Receipts() []*agentdv1.SkillReceipt {
	if m == nil || len(m.Skills) == 0 {
		return nil
	}
	receipts := make([]*agentdv1.SkillReceipt, 0, len(m.Skills))
	for _, skill := range m.Skills {
		receipts = append(receipts, &agentdv1.SkillReceipt{
			Name:       skill.Name,
			Version:    skill.Version,
			Sha256:     skill.SHA256,
			SourceKind: skill.SourceKind,
			FileCount:  skill.FileCount,
			TotalBytes: skill.TotalBytes,
		})
	}
	return receipts
}

func writeInlineSkillFiles(dst string, files []*agentdv1.SkillFile, entries *int, remaining *int64) error {
	seen := make(map[string]struct{}, len(files))
	for _, f := range files {
		if f == nil {
			return errors.New("nil skill file entry")
		}
		rel, err := ValidateSkillRelativePath(f.GetPath())
		if err != nil {
			return err
		}
		if _, dup := seen[rel]; dup {
			return fmt.Errorf("duplicate inline skill file %q", f.GetPath())
		}
		seen[rel] = struct{}{}
		*entries++
		if *entries > MaxSkillEntries {
			return errors.New("skill exceeds file and directory limit")
		}
		data := f.GetContent()
		if int64(len(data)) > *remaining {
			return errors.New("skill exceeds size limit")
		}
		*remaining -= int64(len(data))
		target := filepath.Join(dst, rel)
		if _, within := pathWithin(dst, target); !within {
			return fmt.Errorf("skill file %q escapes destination", f.GetPath())
		}
		if err := os.MkdirAll(filepath.Dir(target), 0o700); err != nil {
			return err
		}
		mode := fs.FileMode(0o600)
		if f.GetExecutable() {
			mode = 0o700
		}
		if err := os.WriteFile(target, data, mode); err != nil {
			return err
		}
	}
	return nil
}

func hashSkillTree(dir string) (string, int32, int64, error) {
	type fileEntry struct {
		rel  string
		path string
		exec bool
		size int64
	}
	var list []fileEntry
	err := filepath.WalkDir(dir, func(p string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil || p == dir {
			return walkErr
		}
		if entry.IsDir() {
			return nil
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("unexpected non-regular file %q in materialized skill", p)
		}
		rel, err := filepath.Rel(dir, p)
		if err != nil {
			return err
		}
		list = append(list, fileEntry{
			rel:  filepath.ToSlash(rel),
			path: p,
			exec: info.Mode().Perm()&0o111 != 0,
			size: info.Size(),
		})
		return nil
	})
	if err != nil {
		return "", 0, 0, err
	}
	sort.Slice(list, func(i, j int) bool { return list[i].rel < list[j].rel })
	h := sha256.New()
	var totalBytes int64
	for _, item := range list {
		execFlag := "0"
		if item.exec {
			execFlag = "1"
		}
		_, _ = fmt.Fprintf(h, "%s\x00%s\x00%d\x00", item.rel, execFlag, item.size)
		f, err := os.Open(item.path)
		if err != nil {
			return "", 0, 0, err
		}
		n, copyErr := io.Copy(h, f)
		closeErr := f.Close()
		if err := errors.Join(copyErr, closeErr); err != nil {
			return "", 0, 0, err
		}
		totalBytes += n
	}
	return hex.EncodeToString(h.Sum(nil)), int32(len(list)), totalBytes, nil
}
