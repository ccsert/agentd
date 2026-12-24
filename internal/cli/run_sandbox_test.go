package cli

import (
	"path/filepath"
	"strings"
	"testing"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestRunSandboxOptionsApplyAndValidation(t *testing.T) {
	dir := t.TempDir()
	shared := filepath.Join(dir, "team-shared")

	opts := runOptions{
		runtime:     "codex",
		prompt:      "hi",
		questions:   "unattended",
		workdir:     dir,
		dockerImage: "agentd-sandbox:local",
		runExtensionOptions: runExtensionOptions{
			runSandboxOptions: runSandboxOptions{
				sandboxScope:     "user:alice",
				sandboxRuntime:   "runsc",
				sandboxLifecycle: "per_session",
				sandboxIdleTTL:   120,
				extraMounts:      []string{shared + ":/shared:ro", shared + ":/shared-rw:rw"},
				sandboxMemoryMB:  1024,
				sandboxCPUs:      1.5,
				sandboxPids:      128,
			},
		},
	}
	spec, err := opts.spec()
	if err != nil {
		t.Fatalf("spec(): %v", err)
	}
	if err := opts.applyRunSandbox(spec); err != nil {
		t.Fatalf("applyRunSandbox: %v", err)
	}
	ws := spec.GetWorkspace()
	if ws.GetMode() != agentdv1.WorkspaceMode_WORKSPACE_MODE_DOCKER {
		t.Fatalf("workspace mode = %s, want DOCKER", ws.GetMode())
	}
	sb := ws.GetSandbox()
	if sb.GetSandboxScopeId() != "user:alice" || sb.GetContainerRuntime() != "runsc" ||
		sb.GetLifecycleMode() != agentdv1.SandboxLifecycleMode_SANDBOX_LIFECYCLE_MODE_PER_SESSION ||
		sb.GetIdleTtlSeconds() != 120 {
		t.Fatalf("unexpected sandbox spec: %+v", sb)
	}
	if sb.GetLimits().GetMemoryMb() != 1024 || sb.GetLimits().GetCpus() != 1.5 ||
		sb.GetLimits().GetPidsLimit() != 128 || !sb.GetLimits().GetReadOnlyRootfs() {
		t.Fatalf("unexpected sandbox limits: %+v", sb.GetLimits())
	}
	if len(sb.GetExtraMounts()) != 2 || !sb.GetExtraMounts()[0].GetReadOnly() || sb.GetExtraMounts()[1].GetReadOnly() ||
		sb.GetExtraMounts()[0].GetContainerPath() != "/shared" {
		t.Fatalf("unexpected extra mounts: %+v", sb.GetExtraMounts())
	}

	// Sandbox flags without --docker-image promote workspace mode to DOCKER (relying on daemon default_image).
	optsNoImg := runOptions{
		runtime:   "claude",
		prompt:    "hi",
		questions: "unattended",
		workdir:   dir,
		runExtensionOptions: runExtensionOptions{
			runSandboxOptions: runSandboxOptions{sandboxScope: "user:bob", forceNewContainer: true},
		},
	}
	spec2, err := optsNoImg.spec()
	if err != nil {
		t.Fatal(err)
	}
	if err := optsNoImg.applyRunSandbox(spec2); err != nil {
		t.Fatal(err)
	}
	if spec2.GetWorkspace().GetMode() != agentdv1.WorkspaceMode_WORKSPACE_MODE_DOCKER || !spec2.GetWorkspace().GetSandbox().GetForceNewContainer() {
		t.Fatalf("expected DOCKER promotion without --docker-image, got %+v", spec2.GetWorkspace())
	}

	// Reject invalid flags.
	for _, tc := range []struct {
		name string
		sb   runSandboxOptions
		want string
	}{
		{"bad lifecycle", runSandboxOptions{sandboxLifecycle: "forever"}, "invalid --sandbox-lifecycle"},
		{"idle ttl with per_run", runSandboxOptions{sandboxLifecycle: "per_run", sandboxIdleTTL: 30}, "--sandbox-idle-ttl"},
		{"bad extra mount", runSandboxOptions{extraMounts: []string{"/tmp:relative/path"}}, "absolute POSIX path"},
		{"missing colon", runSandboxOptions{extraMounts: []string{"/tmp"}}, "host_path:container_path"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &agentdv1.RunSpec{}
			err := tc.sb.applyRunSandbox(s)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("expected error containing %q, got %v", tc.want, err)
			}
		})
	}
}
