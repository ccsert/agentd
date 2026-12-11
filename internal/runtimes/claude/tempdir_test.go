package claude

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestPrepareClaudeTempDir(t *testing.T) {
	scratch, explicit := t.TempDir(), t.TempDir()
	cmd := &exec.Cmd{Env: []string{"TMPDIR=" + explicit}}
	if owned, err := prepareTempDir(cmd, scratch); err != nil || owned != "" || childEnvValue(cmd.Environ(), "TMPDIR") != explicit {
		t.Fatalf("explicit TMPDIR was not preserved: owned=%q, err=%v", owned, err)
	}
	for _, value := range []string{"", filepath.Join(scratch, "missing")} {
		cmd := &exec.Cmd{Env: []string{"TMPDIR=" + value}}
		owned, err := prepareTempDir(cmd, scratch)
		if err != nil {
			t.Fatal(err)
		}
		if filepath.Dir(owned) != filepath.Join(scratch, "runtime-cfg") || childEnvValue(cmd.Environ(), "TMPDIR") != owned {
			t.Fatalf("invalid fallback %q, env %v", owned, cmd.Environ())
		}
		if !writableTempPath(owned) {
			t.Fatalf("fallback %s is unwritable", owned)
		}
	}
}

func TestClaudeProcessCleansOwnedTempDir(t *testing.T) {
	scratch := t.TempDir()
	session := openFake(t, "stream", &pb.RunSpec{
		Workspace: &pb.WorkspaceSpec{EnvVars: map[string]string{"TMPDIR": filepath.Join(scratch, "unwritable")}},
	}, nil, scratch)
	owned := childEnvValue(session.cmd.Environ(), "TMPDIR")
	if filepath.Dir(owned) != filepath.Join(scratch, "runtime-cfg") {
		t.Fatalf("child TMPDIR = %q", owned)
	}
	_ = session.Close(t.Context(), true)
	if _, err := os.Stat(owned); !os.IsNotExist(err) {
		t.Fatalf("child TMPDIR still exists after close: %v", err)
	}
}
