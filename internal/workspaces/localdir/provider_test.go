package localdir

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestPrepare(t *testing.T) {
	root := t.TempDir()
	allowed := filepath.Join(root, "allowed")
	inside := filepath.Join(allowed, "child")
	outside := filepath.Join(root, "allowed-other")
	file := filepath.Join(allowed, "file")
	escape := filepath.Join(allowed, "escape")
	for _, dir := range []string{inside, outside} {
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(file, nil, 0600); err != nil {
		t.Fatal(err)
	}
	linkErr := os.Symlink(outside, escape)
	real, err := filepath.EvalSymlinks(inside)
	if err != nil {
		t.Fatal(err)
	}
	relative, err := filepath.Rel(root, inside)
	if err != nil {
		t.Fatal(err)
	}
	t.Chdir(root)
	roots := []string{filepath.Join(root, "missing-root"), allowed}
	for _, tc := range []struct {
		name, path, want string
		unrestricted     bool
	}{
		{"relative", relative, "", false},
		{"unrestricted", inside, "", true},
		{"outside", outside, "outside configured", false},
		{"escape", escape, "outside configured", false},
		{"missing", filepath.Join(allowed, "missing"), "evaluate symlinks", false},
		{"file", file, "not an existing directory", false},
		{"blank", " ", "local_path is required", false},
		{"nil", "", "local_path is required", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.name == "escape" && linkErr != nil {
				t.Skip(linkErr)
			}
			p := New(roots)
			if tc.unrestricted {
				p = New(nil)
			}
			var spec *agentdv1.WorkspaceSpec
			if tc.name != "nil" {
				spec = &agentdv1.WorkspaceSpec{LocalPath: tc.path}
			}
			got, err := p.Prepare(t.Context(), "session", spec)
			if tc.want != "" {
				if err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Fatalf("Prepare = %v, %v", got, err)
				}
			} else if err != nil || got.Path != real || got.Driver != "local_dir" || got.ManagedWT || p.Mode() != agentdv1.WorkspaceMode_WORKSPACE_MODE_LOCAL_DIR {
				t.Fatalf("Prepare = %v, %v", got, err)
			}
		})
	}
}

func TestCanonicalWriteConflictKey(t *testing.T) {
	dir := t.TempDir()
	link := filepath.Join(t.TempDir(), "alias")
	if err := os.Symlink(dir, link); err != nil {
		t.Skip(err)
	}
	p := New(nil)
	spec := &agentdv1.WorkspaceSpec{LocalPath: link}
	prepared, err := p.Prepare(t.Context(), "session", spec)
	if err != nil {
		t.Fatal(err)
	}
	key, err := p.WriteConflictKey(t.Context(), spec)
	if err != nil || key != "dir:"+prepared.Path || prepared.WriteConflictKey != key {
		t.Fatalf("alias conflict key = %q, prepared key = %q, %v", key, prepared.WriteConflictKey, err)
	}
	missing := filepath.Join(dir, "missing")
	key, err = p.WriteConflictKey(t.Context(), &agentdv1.WorkspaceSpec{LocalPath: missing})
	if err != nil || key != "dir:"+missing {
		t.Fatalf("unresolved conflict key = %q, %v", key, err)
	}
}
