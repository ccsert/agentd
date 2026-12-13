package ephemeral

import (
	"os"
	"path/filepath"
	"testing"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestSessionScopedEphemeralReuse(t *testing.T) {
	scratch := filepath.Join(t.TempDir(), "scratch")
	if err := os.MkdirAll(scratch, 0o700); err != nil {
		t.Fatal(err)
	}
	p := New(scratch)
	spec := &pb.WorkspaceSpec{
		Mode:                  pb.WorkspaceMode_WORKSPACE_MODE_EPHEMERAL,
		ReuseExistingWorktree: true,
	}

	first, err := p.Prepare(t.Context(), "session-123", spec)
	if err != nil {
		t.Fatalf("first Prepare failed: %v", err)
	}
	if !first.ManagedWT || first.CleanupPolicy != pb.WorktreeCleanupPolicy_WORKTREE_CLEANUP_POLICY_KEEP {
		t.Fatalf("unexpected prepared metadata: %+v", first)
	}
	marker := filepath.Join(first.Path, "note.txt")
	if err := os.WriteFile(marker, []byte("hello"), 0o600); err != nil {
		t.Fatal(err)
	}

	second, err := p.Prepare(t.Context(), "session-123", spec)
	if err != nil {
		t.Fatalf("second Prepare failed: %v", err)
	}
	if second.Path != first.Path {
		t.Fatalf("expected reused session dir %q, got %q", first.Path, second.Path)
	}
	if _, err := os.Stat(marker); err != nil {
		t.Fatalf("expected existing file to persist in reused session dir: %v", err)
	}

	if err := p.Cleanup(t.Context(), "session-123", second); err != nil {
		t.Fatalf("Cleanup failed: %v", err)
	}
	if _, err := os.Stat(second.Path); !os.IsNotExist(err) {
		t.Fatalf("expected directory removed after Cleanup, err=%v", err)
	}
}
