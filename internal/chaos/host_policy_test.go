package chaos_test

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"agentd.dev/agentd/internal/runtimes/pi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
)

// Missing executables are deliberate. A launch attempt would produce a
// different failure, so these results prove validation happened beforehand.
func TestHostUnsupportedPolicyPreflight(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	p := launchChaosProfile(t, t.Context(), chaosProfileTempDir(t), "unsupported")
	p.connect(t, ctx)
	if err := p.app.Runtimes.Upsert(hostDriver(t, "cursor")); err != nil {
		t.Fatal(err)
	}
	if err := p.app.Runtimes.Upsert(pi.New(filepath.Join(t.TempDir(), "missing"))); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ driver, mode, config, reason string }{
		{"cursor", "ask", "", "approval_mode=ask"},
		{"cursor", "auto_safe", "", "approval_mode=auto_safe"},
		{"cursor", "unattended", "", "approval_mode=unattended"},
		{"pi", "ask", "include", "user_configuration_mode=include"},
		{"pi", "auto_safe", "include", "user_configuration_mode=include"},
	} {
		t.Run(tc.driver+"-"+tc.mode, func(t *testing.T) {
			spec := &pb.RunSpec{RuntimeId: tc.driver, ApprovalMode: tc.mode, UserConfigurationMode: tc.config, Prompt: "test",
				Workspace: &pb.WorkspaceSpec{Mode: pb.WorkspaceMode_WORKSPACE_MODE_LOCAL_DIR, LocalPath: p.workspaceRoot}}
			_, err := p.client.StartRun(ctx, chaosAuth(&pb.StartRunRequest{Spec: spec}, p.token))
			var ce *connect.Error
			if !errors.As(err, &ce) || ce.Code() != connect.CodeFailedPrecondition || len(ce.Details()) != 1 {
				t.Fatalf("expected a typed precondition failure, got %v", err)
			}
			value, err := ce.Details()[0].Value()
			failure, ok := value.(*pb.FailureDetail)
			if err != nil || !ok || failure.Code != pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION || !strings.Contains(failure.Message, tc.reason) {
				t.Fatalf("missing unsupported option detail: %v, %v", value, err)
			}
			if p.app.Kernel.ActiveRunCount() != 0 {
				t.Fatal("failed preflight left a run active")
			}
		})
	}
}
