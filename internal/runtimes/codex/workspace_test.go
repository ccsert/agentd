package codex

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestNativeCodexWorkspaceWrite(t *testing.T) {
	exe, _ := isolateNativeCodex(t)
	d := NewWithSessionStore(exe, t.TempDir())
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	cwd, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	req := spi.OpenRequest{ResolvedWorkdir: cwd, Spec: &pb.RunSpec{ApprovalMode: "auto", UserQuestionsMode: "host", RequireWorkspaceWrite: true}}
	session, err := d.OpenSession(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	closeSession(t, session)
}

func TestWorkspaceWriteRequiresConfirmationBeforeDelivery(t *testing.T) {
	for _, scenario := range []string{"sandbox-missing", "sandbox-readonly", "sandbox-unbounded", "sandbox-mismatch", "sandbox-approval", "sandbox-root"} {
		t.Run(scenario, func(t *testing.T) {
			d := fakeDriver(t, scenario)
			_, err := d.OpenSession(t.Context(), spi.OpenRequest{ResolvedWorkdir: t.TempDir(), Spec: &pb.RunSpec{Prompt: "must not be delivered", ApprovalMode: "auto", RequireWorkspaceWrite: true}})
			var failure *spi.StartupError
			if !errors.As(err, &failure) || failure.Code != pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION {
				t.Fatalf("err=%v", err)
			}
		})
	}
}

func TestWorkspaceWriteIsOptIn(t *testing.T) {
	for _, approval := range []string{"", "auto", "ask", "auto_safe", "unattended"} {
		spec := &pb.RunSpec{ApprovalMode: approval}
		req := spi.OpenRequest{ResolvedWorkdir: t.TempDir(), Spec: spec}
		_, p, err := sessionConfig(req)
		if err != nil || p.Sandbox != "" || p.Config["sandbox_workspace_write"] != nil {
			t.Fatalf("unexpected sandbox for %q", approval)
		}
		spec.RequireWorkspaceWrite = true
		_, p, err = sessionConfig(req)
		if approval != "auto" {
			if err == nil {
				t.Fatalf("accepted %q", approval)
			}
		} else if err != nil || p.Sandbox != "workspace-write" || p.ApprovalPolicy != "never" {
			t.Fatalf("params=%+v err=%v", p, err)
		}
	}
}
