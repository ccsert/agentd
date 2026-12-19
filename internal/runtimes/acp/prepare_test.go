package acp

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestDSHProcessPreparedWithoutPromptOrSession(t *testing.T) {
	t.Setenv("DSH_HOME", t.TempDir())
	d := fakeDriver(t, "host", false)
	d.spec.ID = "dsh"
	if d.SupportsProcessPreparation() {
		t.Fatal("custom preset opted in")
	}
	d.spec.Source = "builtin"
	scratch := t.TempDir()
	target := t.TempDir()
	req := spi.OpenRequest{ResolvedWorkdir: target, Spec: &pb.RunSpec{RuntimeId: "dsh", RunId: "first", SessionId: "thread", ApprovalMode: "auto_safe", UserQuestionsMode: "host", Prompt: "hello", InputId: "first"}}
	p, err := d.PrepareProcess(t.Context(), scratch)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Discard()
	if p.(*preparedProcess).session.NativeSessionHandle() != "" {
		t.Fatal("allocated a native session early")
	}
	sess, err := p.OpenSession(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	if sess != p.(*preparedProcess).session || sess.NativeSessionHandle() != "root" {
		t.Fatal("did not claim prepared process")
	}
	s := sess.(*acpSession)
	r := &recordReader{t: t, events: s.Events(), streamID: s.StreamID()}
	if event := r.control(turnStarted); event.InputId != "first" {
		t.Fatal("wrong first prompt")
	}
	r.text("prompt:hello")
	r.control(turnEnded)
	assertClose(t, s, r)
	if dirs, err := os.ReadDir(filepath.Join(scratch, "runtime-cfg")); err != nil || len(dirs) != 0 {
		t.Fatal("scratch survived process")
	}
}

func TestDSHLaunchEnvironmentForcesColdStart(t *testing.T) {
	t.Setenv("DSH_HOME", t.TempDir())
	d := fakeDriver(t, "host", false)
	d.spec.ID, d.spec.Source = "dsh", "builtin"
	p, err := d.PrepareProcess(t.Context(), t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer p.Discard()
	target := t.TempDir()
	if err := os.WriteFile(filepath.Join(target, ".env"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := p.OpenSession(t.Context(), spi.OpenRequest{ResolvedWorkdir: target, Spec: &pb.RunSpec{ApprovalMode: "ask"}}); !errors.Is(err, spi.ErrWarmUnavailable) {
		t.Fatalf("ignored project configuration: %v", err)
	}
}

func TestDSHLegacySettingsAreUntouched(t *testing.T) {
	home := t.TempDir()
	t.Setenv("DSH_HOME", home)
	d := fakeDriver(t, "host", false)
	d.spec.ID, d.spec.Source = "dsh", "builtin"
	d.spec.Executable = filepath.Join(home, "must-not-run")
	if err := os.WriteFile(filepath.Join(home, "settings.yaml"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	if d.SupportsProcessPreparation() {
		t.Fatal("legacy profile allows early migration")
	}
	if _, err := d.PrepareProcess(t.Context(), t.TempDir()); !errors.Is(err, spi.ErrWarmUnavailable) {
		t.Fatalf("expected refusal before executable lookup: %v", err)
	}
}
