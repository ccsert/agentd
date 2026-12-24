package spi

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestSandboxStagingContextAndScopeHash(t *testing.T) {
	staging := SandboxStagingPaths{
		RunID:      "run-1",
		ConfigDir:  "/tmp/cfg",
		SkillsDir:  "/tmp/skills",
		SessionDir: "/tmp/session",
		TmpDir:     "/tmp/tmp",
	}
	ctx := WithSandboxStaging(context.Background(), staging)
	got, ok := SandboxStagingFromContext(ctx)
	if !ok || got.RunID != "run-1" || got.SessionDir != "/tmp/session" {
		t.Fatalf("unexpected staging roundtrip: ok=%v got=%+v", ok, got)
	}
	h1, err := SandboxScopeHash("user:u01")
	if err != nil || len(h1) != 32 {
		t.Fatalf("SandboxScopeHash valid = (%q, %v)", h1, err)
	}
	h2, err := SandboxScopeHash("user:u02")
	if err != nil || h1 == h2 {
		t.Fatalf("distinct scopes must produce distinct hashes: %q vs %q (%v)", h1, h2, err)
	}
	if _, err := SandboxScopeHash(""); err == nil {
		t.Fatal("expected empty scope to fail")
	}
	if _, err := SandboxScopeHash("bad\nscope"); err == nil {
		t.Fatal("expected control char scope to fail")
	}
}

func TestMaterializeSkillsOutputDirAndPromptRoot(t *testing.T) {
	outDir := filepath.Join(t.TempDir(), "skills")
	mat, err := MaterializeSkillsWithOptions([]*agentdv1.SkillSpec{{
		Name:        "excel-helper",
		Description: "Analyze spreadsheets",
		Content:     "Use openpyxl.",
	}}, SkillMaterializeOptions{OutputDir: outDir})
	if err != nil {
		t.Fatalf("MaterializeSkillsWithOptions: %v", err)
	}
	if _, err := os.Stat(filepath.Join(outDir, "excel-helper", "SKILL.md")); err != nil {
		t.Fatalf("expected SKILL.md inside explicit OutputDir: %v", err)
	}
	prompt := mat.PromptSectionWithRoot("/run/agentd/skills")
	if !strings.Contains(prompt, "SKILL.md: /run/agentd/skills/excel-helper/SKILL.md") {
		t.Fatalf("unexpected sandbox prompt section:\n%s", prompt)
	}
}
