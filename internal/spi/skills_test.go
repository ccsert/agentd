package spi

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func writeSkillTestFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestMaterializeSkillsPreservesOwnerExecute(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Unix execute bits")
	}
	source := t.TempDir()
	script := filepath.Join(source, "scripts", "check.sh")
	if err := os.Mkdir(filepath.Dir(script), 0o700); err != nil {
		t.Fatal(err)
	}
	writeSkillTestFile(t, filepath.Join(source, "SKILL.md"), "Run the check.")
	writeSkillTestFile(t, script, "#!/bin/sh\nexit 0\n")
	if err := os.Chmod(script, 0o671); err != nil {
		t.Fatal(err)
	}
	result, err := MaterializeSkillsIn(t.TempDir(), []*pb.SkillSpec{{Name: "check", SourceDir: source}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = result.Cleanup() })
	for path, mode := range map[string]os.FileMode{
		result.Skills[0].SkillFile: 0o600, filepath.Join(result.Skills[0].Dir, "scripts", "check.sh"): 0o700,
	} {
		info, err := os.Stat(path)
		if err != nil || info.Mode().Perm() != mode {
			t.Fatalf("%s: expected mode %o, got %v (%v)", path, mode, info, err)
		}
	}
}

func TestMaterializeSkills(t *testing.T) {
	got, err := MaterializeSkills(nil, nil)
	if err != nil || got != nil {
		t.Fatalf("empty skills = %v, %v", got, err)
	}
	allowed := t.TempDir()
	source := filepath.Join(allowed, "source")
	if err := os.MkdirAll(filepath.Join(source, "references"), 0o700); err != nil {
		t.Fatal(err)
	}
	writeSkillTestFile(t, filepath.Join(source, "references", "guide.md"), "guide")
	writeSkillTestFile(t, filepath.Join(source, "SKILL.md"), "source instructions")
	got, err = MaterializeSkills([]*pb.SkillSpec{
		{Name: "copied", Description: "Source\ninstructions", SourceDir: source},
		{Name: "overridden", SourceDir: source, Content: "updated instructions"},
		{Name: "inline_1", Content: "inline instructions"},
	}, []string{allowed})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = got.Cleanup() })
	check := func(path, want string, mode os.FileMode) {
		t.Helper()
		if _, within := pathWithin(source, path); within {
			t.Fatalf("projected file is under the source: %q", path)
		}
		if want != "" {
			content, err := os.ReadFile(path)
			if err != nil || string(content) != want {
				t.Fatalf("read %q = %q, %v", path, content, err)
			}
		}
		if info, err := os.Stat(path); err != nil || (runtime.GOOS != "windows" && info.Mode().Perm() != mode) {
			t.Fatalf("stat %q = %v, %v", path, info, err)
		}
	}
	check(got.RootDir, "", 0o700)
	check(got.Skills[0].SkillFile, "source instructions", 0o600)
	check(filepath.Join(got.Skills[0].Dir, "references", "guide.md"), "guide", 0o600)
	check(got.Skills[1].SkillFile, "updated instructions", 0o600)
	check(got.Skills[2].SkillFile, "inline instructions", 0o600)
	if prompt := got.PromptSection(); !strings.HasPrefix(prompt, "## Loaded Skills\n\n- **copied** — Source instructions") ||
		!strings.Contains(prompt, "native skill catalog") || !strings.Contains(prompt, got.Skills[2].SkillFile) || prompt != got.PromptSection() {
		t.Fatalf("unexpected prompt %q", prompt)
	}
	if err := got.Cleanup(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(got.RootDir); !os.IsNotExist(err) {
		t.Fatalf("projection still exists: %v", err)
	}
}

func TestMaterializeSkillsRejectsUnsafeOrIncompletePackages(t *testing.T) {
	temp := t.TempDir()
	t.Setenv("TMPDIR", temp)
	t.Setenv("TMP", temp)
	source := t.TempDir()
	allowed := t.TempDir()
	reject := func(skill *pb.SkillSpec, roots []string) {
		t.Helper()
		got, err := MaterializeSkills([]*pb.SkillSpec{{Name: "first", Content: "first"}, skill}, roots)
		if err == nil || got != nil {
			t.Fatalf("invalid projection accepted: %v, %v", got, err)
		}
		entries, err := os.ReadDir(temp)
		if err != nil || len(entries) != 0 {
			t.Fatalf("incomplete projection remains: %v, %v", entries, err)
		}
	}
	for _, name := range []string{"", "../escape", "a/b", "Upper", strings.Repeat("a", 65)} {
		reject(&pb.SkillSpec{Name: name, Content: "invalid"}, nil)
	}
	reject(&pb.SkillSpec{Name: "first", Content: "duplicate"}, nil)
	reject(&pb.SkillSpec{Name: "missing"}, nil)
	reject(&pb.SkillSpec{Name: "missing_file", SourceDir: source}, nil)
	reject(&pb.SkillSpec{Name: "outside", SourceDir: source, Content: "content"}, []string{allowed})
	if link := filepath.Join(allowed, "linked-source"); os.Symlink(source, link) == nil {
		reject(&pb.SkillSpec{Name: "outside", SourceDir: link, Content: "content"}, []string{allowed})
	}
	entry := filepath.Join(source, "linked-file")
	if os.Symlink(filepath.Join(source, "missing"), entry) == nil {
		reject(&pb.SkillSpec{Name: "symlink", SourceDir: source, Content: "content"}, nil)
		if err := os.Remove(entry); err != nil {
			t.Fatal(err)
		}
	}
	large := filepath.Join(source, "large")
	writeSkillTestFile(t, large, "")
	if err := os.Truncate(large, maxSkillBytes); err != nil {
		t.Fatal(err)
	}
	reject(&pb.SkillSpec{Name: "size", SourceDir: source, Content: "content"}, nil)
	if err := os.Remove(large); err != nil {
		t.Fatal(err)
	}
	for i := range maxSkillEntries + 1 {
		writeSkillTestFile(t, filepath.Join(source, fmt.Sprint(i)), "")
	}
	reject(&pb.SkillSpec{Name: "count", SourceDir: source, Content: "content"}, nil)
}

func TestMaterializeSkillsInProfileScratch(t *testing.T) {
	scratch := filepath.Join(t.TempDir(), "profile-tmp")
	skills := []*pb.SkillSpec{{Name: "inline", Content: "instructions"}}
	result, err := MaterializeSkillsIn(scratch, skills, nil)
	if err != nil {
		t.Fatal(err)
	}
	if parent := filepath.Dir(result.RootDir); parent != filepath.Join(scratch, "skills") {
		t.Fatalf("projection parent = %q", parent)
	}
	info, err := os.Stat(filepath.Dir(result.RootDir))
	if err != nil || runtime.GOOS != "windows" && info.Mode().Perm() != 0o700 {
		t.Fatalf("projection parent mode = %v, %v", info, err)
	}
	if err := result.Cleanup(); err != nil {
		t.Fatal(err)
	}
	if _, err := MaterializeSkillsIn(scratch, append(skills, skills[0]), nil); err == nil {
		t.Fatal("accepted duplicate skill")
	}
	entries, err := os.ReadDir(filepath.Join(scratch, "skills"))
	if err != nil || len(entries) != 0 {
		t.Fatalf("incomplete skill projection remains: %v, %v", entries, err)
	}
}

func TestMaterializeSkillsInlineFilesAndReceipts(t *testing.T) {
	scratch := t.TempDir()
	spec := &pb.SkillSpec{
		Name:    "multi_inline",
		Version: "1.2.3",
		Files: []*pb.SkillFile{
			{Path: "SKILL.md", Content: []byte("# Multi-file skill\n")},
			{Path: "scripts/lint.sh", Content: []byte("#!/bin/sh\necho ok\n"), Executable: true},
		},
	}
	res, err := MaterializeSkillsIn(scratch, []*pb.SkillSpec{spec}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = res.Cleanup() })
	receipts := res.Receipts()
	if len(receipts) != 1 {
		t.Fatalf("expected 1 receipt, got %d", len(receipts))
	}
	rcpt := receipts[0]
	if rcpt.GetName() != "multi_inline" || rcpt.GetVersion() != "1.2.3" || rcpt.GetSourceKind() != "inline_files" ||
		rcpt.GetFileCount() != 2 || len(rcpt.GetSha256()) != 64 || rcpt.GetTotalBytes() == 0 {
		t.Fatalf("unexpected receipt: %+v", rcpt)
	}
	if runtime.GOOS != "windows" {
		info, err := os.Stat(filepath.Join(res.Skills[0].Dir, "scripts", "lint.sh"))
		if err != nil || info.Mode().Perm() != 0o700 {
			t.Fatalf("expected executable 0700 mode, got %v (%v)", info, err)
		}
	}
	// Reject path traversal in inline files.
	if _, err := MaterializeSkillsIn(scratch, []*pb.SkillSpec{{
		Name:    "bad_path",
		Content: "ok",
		Files:   []*pb.SkillFile{{Path: "../escape.txt", Content: []byte("nope")}},
	}}, nil); err == nil {
		t.Fatal("expected traversal path rejection")
	}
}
