package ephemeral

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestSessionWorkspacePrivateLeaf(t *testing.T) {
	for _, kind := range []string{"file", "link", "public"} {
		t.Run(kind, func(t *testing.T) {
			if runtime.GOOS == "windows" && kind != "file" {
				t.Skip("requires Unix mode or symlink support")
			}
			p := New(filepath.Join(t.TempDir(), "scratch"))
			ws := &pb.WorkspaceSpec{Mode: p.Mode(), ReuseExistingWorktree: true}
			prepared, err := p.Prepare(t.Context(), "session", ws)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.Remove(prepared.Path); err != nil {
				t.Fatal(err)
			}
			switch kind {
			case "file":
				err = os.WriteFile(prepared.Path, []byte("other file"), 0o600)
			case "public":
				err = os.Mkdir(prepared.Path, 0o700)
				if err == nil {
					err = os.Chmod(prepared.Path, 0o755)
				}
			case "link":
				err = os.Symlink(t.TempDir(), prepared.Path)
			}
			if err != nil {
				t.Fatal(err)
			}
			if _, err := p.Prepare(t.Context(), "session", ws); err == nil {
				t.Error("reused an invalid leaf")
			}
			if err := p.Cleanup(t.Context(), "session", prepared); err == nil {
				t.Error("cleaned an invalid leaf")
			}
			if _, err := os.Lstat(prepared.Path); err != nil {
				t.Fatal("replacement was removed")
			}
		})
	}
}

func TestSessionWorkspaceIdentity(t *testing.T) {
	ctx := t.Context()
	scratch := filepath.Join(t.TempDir(), "new", "scratch")
	p := New(scratch)
	ws := &pb.WorkspaceSpec{Mode: p.Mode(), ReuseExistingWorktree: true}
	if _, err := p.Prepare(ctx, "   ", ws); err == nil {
		t.Fatal("accepted blank session")
	}
	key, err := p.SessionWriteConflictKey(ctx, "session", ws)
	if err != nil || key == "" {
		t.Fatalf("session key %q: %v", key, err)
	}
	if _, err := os.Lstat(scratch); !os.IsNotExist(err) {
		t.Fatal("lease lookup created a directory")
	}
	dir, err := p.Prepare(ctx, "session", ws)
	if err != nil || dir.WriteConflictKey != key {
		t.Fatalf("directory and lease key disagree: %v", err)
	}
	if got, err := p.CleanupRunWorkspace(ctx, "another", dir, spi.WorkspaceCleanupOptions{Force: true}); err == nil || got.Cleaned {
		t.Fatal("foreign session removed a retained workspace")
	}
	independent, err := p.PrepareRun(ctx, filepath.Base(dir.Path), &pb.WorkspaceSpec{Mode: p.Mode()})
	if err != nil || independent.Path == dir.Path {
		t.Fatal("run and session namespaces collide")
	}
	if err := p.Cleanup(ctx, "session", independent); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(dir.Path); err != nil {
		t.Fatal("run cleanup removed a session directory")
	}
}
