package gitworktree

import (
	"errors"
	"net/url"
	"path/filepath"
	"testing"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestManagedLocalSourcePolicy(t *testing.T) {
	root := t.TempDir()
	p := New(filepath.Join(root, "cache"), filepath.Join(root, "managed"))
	path, err := canonicalDir(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	ctx := spi.WithWorkspaceSourcePolicy(t.Context(), func(string) bool { return false })
	fileURL := (&url.URL{Scheme: "file", Path: filepath.ToSlash(path)}).String()
	for _, ws := range []*pb.WorkspaceSpec{
		{LocalPath: path}, {RepoUrl: path}, {RepoUrl: fileURL}, {WorktreePath: path, ReuseExistingWorktree: true},
	} {
		_, err := p.Prepare(ctx, "session", ws)
		var denied *spi.StartupError
		if !errors.As(err, &denied) || denied.Code != pb.FailureCode_FAILURE_CODE_WORKSPACE_ACCESS_DENIED {
			t.Fatalf("unprotected source %v: %v", ws, err)
		}
	}
	ctx = spi.WithWorkspaceSourcePolicy(t.Context(), func(real string) bool { return real == path })
	if p.checkSource(ctx, path) != nil || p.checkDestination(ctx, path, false) == nil {
		t.Fatal("source grant leaked to creation destination")
	}
}
