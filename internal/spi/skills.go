package spi

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

const (
	MaxSkillBytes   = 16 << 20
	MaxSkillEntries = 256
	maxSkillBytes   = MaxSkillBytes
	maxSkillEntries = MaxSkillEntries
	skillFilename   = "SKILL.md"
)

var skillName = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,63}$`)

func ValidateSkillName(name string) error {
	if !skillName.MatchString(name) {
		return fmt.Errorf("invalid skill name %q: expected 1–64 lowercase letters, digits, underscores or hyphens, starting with a letter or digit", name)
	}
	return nil
}

type MaterializedSkill struct {
	Name        string
	Version     string
	Description string
	Dir         string
	SkillFile   string
	SHA256      string
	SourceKind  string
	FileCount   int32
	TotalBytes  int64
}

type MaterializedSkills struct {
	RootDir string
	Skills  []MaterializedSkill
}

func (m *MaterializedSkills) Cleanup() error {
	if m == nil {
		return nil
	}
	return os.RemoveAll(m.RootDir)
}

func (m *MaterializedSkills) PromptSection() string {
	return m.PromptSectionWithRoot("")
}

// PromptSectionWithRoot renders the loaded skills index. When sandboxRoot is
// non-empty, SKILL.md paths are formatted relative to that POSIX sandbox path.
func (m *MaterializedSkills) PromptSectionWithRoot(sandboxRoot string) string {
	if m == nil || len(m.Skills) == 0 {
		return ""
	}
	var out strings.Builder
	out.WriteString("## Loaded Skills\n\n")
	for _, skill := range m.Skills {
		fmt.Fprintf(&out, "- **%s**", skill.Name)
		if description := strings.Join(strings.Fields(skill.Description), " "); description != "" {
			fmt.Fprintf(&out, " — %s", description)
		}
		skillFile := skill.SkillFile
		if sandboxRoot != "" {
			skillFile = strings.TrimRight(sandboxRoot, "/") + "/" + skill.Name + "/" + skillFilename
		}
		fmt.Fprintf(&out, "\n  SKILL.md: %s\n", skillFile)
	}
	out.WriteString("\nThese are materialized skill files. When a skill is needed, use its listed SKILL.md if the native skill catalog does not expose it. Do not assume a skill name is a callable tool.\n")
	return out.String()
}

// SkillMaterializeOptions configures skill projection and kernel-verified remote caches.
type SkillMaterializeOptions struct {
	ScratchRoot  string
	OutputDir    string
	AllowedRoots []string
	// SourceDirs maps skill name -> kernel-verified local directory (e.g. remote bundle cache).
	// Entries here bypass AllowedRoots because they were validated and cached by the kernel.
	SourceDirs map[string]string
	// SourceKinds maps skill name -> receipt source_kind label ("remote_bundle", "remote_bundle_cached").
	SourceKinds map[string]string
}

// MaterializeSkills copies standard skill packages into a private directory
// outside the worktree. The caller cleans up the directory after the session.
func MaterializeSkills(skills []*agentdv1.SkillSpec, allowedRoots []string) (*MaterializedSkills, error) {
	return MaterializeSkillsWithOptions(skills, SkillMaterializeOptions{AllowedRoots: allowedRoots})
}

// MaterializeSkillsIn projects skills below the profile's private scratch root
// when configured. An empty scratch root uses the OS temporary directory.
func MaterializeSkillsIn(scratchRoot string, skills []*agentdv1.SkillSpec, allowedRoots []string) (*MaterializedSkills, error) {
	return MaterializeSkillsWithOptions(skills, SkillMaterializeOptions{ScratchRoot: scratchRoot, AllowedRoots: allowedRoots})
}

// MaterializeSkillsWithOptions projects local, inline, multi-file inline, or
// kernel-cached remote skill packages into an isolated per-run directory and
// computes deterministic receipts for each materialized skill.
func MaterializeSkillsWithOptions(skills []*agentdv1.SkillSpec, opts SkillMaterializeOptions) (_ *MaterializedSkills, err error) {
	if len(skills) == 0 {
		return nil, nil
	}
	var root string
	if opts.OutputDir != "" {
		if err := os.MkdirAll(opts.OutputDir, 0o700); err != nil {
			return nil, fmt.Errorf("create skill output directory: %w", err)
		}
		info, err := os.Lstat(opts.OutputDir)
		if err != nil {
			return nil, fmt.Errorf("inspect skill output directory: %w", err)
		}
		if !info.IsDir() || info.Mode().Perm()&0o077 != 0 && runtime.GOOS != "windows" {
			return nil, errors.New("skill output directory must be a private directory")
		}
		root = opts.OutputDir
	} else {
		var parent string
		if opts.ScratchRoot != "" {
			parent = filepath.Join(opts.ScratchRoot, "skills")
			if err := os.MkdirAll(parent, 0o700); err != nil {
				return nil, fmt.Errorf("create skill projection root: %w", err)
			}
			info, err := os.Lstat(parent)
			if err != nil {
				return nil, fmt.Errorf("inspect skill projection root: %w", err)
			}
			if !info.IsDir() || info.Mode().Perm()&0o077 != 0 && runtime.GOOS != "windows" {
				return nil, errors.New("skill projection root must be a private directory")
			}
		}
		var err error
		root, err = os.MkdirTemp(parent, "agentd-skills-*")
		if err != nil {
			return nil, fmt.Errorf("create skill projection directory: %w", err)
		}
	}
	result := &MaterializedSkills{RootDir: root, Skills: make([]MaterializedSkill, 0, len(skills))}
	defer func() {
		if err != nil {
			err = errors.Join(err, result.Cleanup())
		}
	}()
	canonicalRoot, err := canonicalSkillPath(root)
	if err != nil {
		return nil, err
	}
	for _, spec := range skills {
		name := spec.GetName()
		if err := ValidateSkillName(name); err != nil {
			return nil, err
		}
		dir := filepath.Join(canonicalRoot, name)
		if err := os.Mkdir(dir, 0o700); err != nil {
			return nil, fmt.Errorf("create directory for skill %q: %w", name, err)
		}
		skill := MaterializedSkill{
			Name:        name,
			Version:     spec.GetVersion(),
			Description: spec.GetDescription(),
			Dir:         dir,
			SkillFile:   filepath.Join(dir, skillFilename),
		}
		sourceKind, err := materializeSkill(spec, skill, canonicalRoot, opts)
		if err != nil {
			return nil, fmt.Errorf("materialize skill %q: %w", name, err)
		}
		digest, fileCount, totalBytes, err := hashSkillTree(dir)
		if err != nil {
			return nil, fmt.Errorf("hash skill %q: %w", name, err)
		}
		skill.SHA256 = digest
		skill.SourceKind = sourceKind
		skill.FileCount = fileCount
		skill.TotalBytes = totalBytes
		result.Skills = append(result.Skills, skill)
	}
	return result, nil
}

func materializeSkill(spec *agentdv1.SkillSpec, skill MaterializedSkill, projectionRoot string, opts SkillMaterializeOptions) (string, error) {
	content := spec.GetContent()
	remaining := int64(MaxSkillBytes - len(content))
	if remaining < 0 {
		return "", errors.New("skill exceeds size limit")
	}
	entries := 0
	sourceKind := ""

	overrideDir := opts.SourceDirs[spec.GetName()]
	sourceDir := spec.GetSourceDir()
	allowedRoots := opts.AllowedRoots
	if overrideDir != "" {
		sourceDir = overrideDir
		allowedRoots = nil // verified by kernel cache
		sourceKind = opts.SourceKinds[spec.GetName()]
		if sourceKind == "" {
			sourceKind = "remote_bundle"
		}
	} else if sourceDir != "" {
		sourceKind = "local_dir"
	}

	if sourceDir != "" {
		src, err := canonicalSkillPath(sourceDir)
		if err != nil {
			return "", fmt.Errorf("resolve source directory: %w", err)
		}
		if _, containsProjection := pathWithin(src, projectionRoot); containsProjection {
			return "", errors.New("skill source contains the temporary projection directory")
		}
		source, err := openSkillSource(src, allowedRoots)
		if err != nil {
			return "", err
		}
		defer source.Close()
		if err := copySkillTree(source, skill.Dir, &entries, &remaining); err != nil {
			return "", err
		}
	}
	if len(spec.GetFiles()) > 0 {
		if sourceKind == "" {
			sourceKind = "inline_files"
		}
		if err := writeInlineSkillFiles(skill.Dir, spec.GetFiles(), &entries, &remaining); err != nil {
			return "", err
		}
	}
	if content != "" {
		if sourceKind == "" {
			sourceKind = "inline"
		}
		if err := os.WriteFile(skill.SkillFile, []byte(content), 0o600); err != nil {
			return "", err
		}
	}
	info, err := os.Stat(skill.SkillFile)
	if err != nil || !info.Mode().IsRegular() {
		return "", errors.New("skill requires a regular SKILL.md file or inline content")
	}
	return sourceKind, nil
}

func canonicalSkillPath(path string) (string, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	return filepath.EvalSymlinks(abs)
}

func pathWithin(root, path string) (string, bool) {
	rel, err := filepath.Rel(root, path)
	return rel, err == nil && filepath.IsLocal(rel)
}

func openSkillSource(path string, allowedRoots []string) (*os.Root, error) {
	if len(allowedRoots) == 0 {
		return os.OpenRoot(path)
	}
	for _, allowed := range allowedRoots {
		if allowed == "" {
			continue
		}
		resolved, err := canonicalSkillPath(allowed)
		if err != nil {
			continue
		}
		rel, within := pathWithin(resolved, path)
		if !within {
			continue
		}
		root, err := os.OpenRoot(resolved)
		if err != nil {
			return nil, err
		}
		source, err := root.OpenRoot(rel)
		root.Close()
		return source, err
	}
	return nil, errors.New("skill source is outside the allowed roots")
}

func copySkillTree(source *os.Root, dst string, entries *int, remaining *int64) error {
	return fs.WalkDir(source.FS(), ".", func(name string, entry fs.DirEntry, err error) error {
		if err != nil || name == "." {
			return err
		}
		*entries++
		if *entries > MaxSkillEntries {
			return errors.New("skill exceeds file and directory limit")
		}
		rel, err := filepath.Localize(name)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if entry.IsDir() {
			return os.Mkdir(target, 0o700)
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("skill entry %q is not a regular file", name)
		}
		return copySkillFile(source, rel, target, info, remaining)
	})
}

func copySkillFile(source *os.Root, rel, target string, expected fs.FileInfo, remaining *int64) error {
	if expected.Size() > *remaining {
		return errors.New("skill exceeds size limit")
	}
	input, err := source.Open(rel)
	if err != nil {
		return err
	}
	defer input.Close()
	info, err := input.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || !os.SameFile(info, expected) {
		return fmt.Errorf("skill entry %q changed during projection", rel)
	}
	mode := fs.FileMode(0o600)
	if expected.Mode()&0o111 != 0 {
		mode = 0o700
	}
	output, err := os.OpenFile(target, os.O_WRONLY|os.O_CREATE|os.O_EXCL, mode)
	if err != nil {
		return err
	}
	n, copyErr := io.Copy(output, io.LimitReader(input, *remaining+1))
	if err := errors.Join(copyErr, output.Close()); err != nil {
		return err
	}
	*remaining -= n
	if *remaining < 0 {
		return errors.New("skill exceeds size limit")
	}
	return nil
}
