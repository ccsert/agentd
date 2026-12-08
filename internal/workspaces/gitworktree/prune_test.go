package gitworktree

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestPruneRestoredWorktreeOrphans(t *testing.T) {
	p, source := controlsRepo(t)
	workspace, err := p.Prepare(t.Context(), "snapshot-source", &pb.WorkspaceSpec{LocalPath: source})
	if err != nil {
		t.Fatal(err)
	}
	data, manifest := exportSnapshot(t, p, workspace.Path)
	orphan := filepath.Join(p.worktreesDir, "restore-crashed")
	active := filepath.Join(p.worktreesDir, "restore-active")
	for _, dest := range []string{orphan, active} {
		if _, err := p.RestoreSnapshot(t.Context(), dest, bytes.NewReader(data), manifest, spi.SnapshotRestoreOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	unrelated := filepath.Join(p.worktreesDir, "restore-unrelated")
	if err := os.Mkdir(unrelated, 0o700); err != nil {
		t.Fatal(err)
	}
	fixtureGit(t, unrelated, "init", "-b", "main")
	put(t, unrelated, "keep", "unrelated")
	inUse := map[string]struct{}{workspace.Path: {}, active: {}}

	if n, _, warnings, err := p.PruneOrphans(t.Context(), inUse, time.Hour, false); err != nil || n != 0 || len(warnings) != 0 {
		t.Fatalf("recent restore pruned: %d, %v, %v", n, warnings, err)
	}
	past := time.Now().Add(-2 * time.Hour)
	if err := os.Chtimes(orphan, past, past); err != nil {
		t.Fatal(err)
	}
	for _, dry := range []bool{true, false} {
		n, size, warnings, err := p.PruneOrphans(t.Context(), inUse, time.Hour, dry)
		if err != nil || n != 1 || size == 0 || len(warnings) != 0 {
			t.Fatalf("prune (dry=%t): %d, %d bytes, %v, %v", dry, n, size, warnings, err)
		}
		if _, err := os.Stat(orphan); dry && err != nil || !dry && !os.IsNotExist(err) {
			t.Fatalf("restore directory (dry=%t): %v", dry, err)
		}
	}
	for _, dest := range []string{active, unrelated, workspace.Path} {
		if _, err := os.Stat(dest); err != nil {
			t.Fatalf("directory %s should remain: %v", dest, err)
		}
	}
}
