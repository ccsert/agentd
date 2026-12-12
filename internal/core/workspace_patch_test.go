package core

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"unicode/utf8"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestWorkspacePatchPreview(t *testing.T) {
	const secret = "private-value-at-the-cutoff"
	r := NewRedactor(secret)
	prefix := strings.Repeat("x", maxWorkspacePatchPreview-4)
	for _, test := range []struct {
		name, raw, want              string
		truncated, providerTruncated bool
	}{
		{"empty", "", "", false, false},
		{"dynamic and known", "+hello " + secret + "\n-Bearer abcdefgh\n", "+hello [REDACTED]\n-[REDACTED]\n", false, false},
		{"assignment", "+password: unknown-value\n", "+[REDACTED]\n", false, false},
		{"across limit", prefix + secret, prefix + "[RED", true, false},
		{"multibyte", prefix + "预览", prefix + "预", true, false},
		{"exact limit", prefix + "1234", prefix + "1234", false, false},
		{"provider cutoff", "+part-of-a-credential", "", true, true},
		{"incomplete key", "+-----BEGIN PRIVATE KEY-----\n+partial", "", true, false},
		{"invalid utf8", "+hello\xff", "", true, false},
		{"provider over budget", strings.Repeat("x", maxWorkspacePatchInput+1), "", true, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			diff := &pb.GetRunDiffResponse{Files: []*pb.ChangedFile{{Path: "src/main.go"}}, Patch: test.raw, PatchTruncated: test.providerTruncated}
			got, truncated := workspacePatchPreview(diff, r)
			if got != test.want || truncated != test.truncated || !utf8.ValidString(got) || len(got) > 32<<10 {
				t.Fatalf("got %d bytes (truncated=%t), want %d (truncated=%t)", len(got), truncated, len(test.want), test.truncated)
			}
		})
	}
}

func TestWorkspacePatchWithheldForSensitiveFiles(t *testing.T) {
	diff := &pb.GetRunDiffResponse{Patch: "+confidential"}
	for range 256 {
		diff.Files = append(diff.Files, &pb.ChangedFile{Path: "main.go"})
	}
	for _, name := range []string{"config/.ENV.prod", ".ssh/config", ".aws/credentials", "a\\.npmrc", "server.PEM", "tls.key", "id_ed25519", "secrets.yaml", "../private", ""} {
		diff.Files = append(diff.Files[:256], &pb.ChangedFile{Path: name, Status: "D"})
		if patch, truncated := workspacePatchPreview(diff, NewRedactor()); patch != "" || !truncated {
			t.Errorf("expected to withhold patch containing %q", name)
		}
	}
}

type patchWorkspace struct {
	spi.WorkspaceProvider
	mode          pb.WorkspaceMode
	managed, fail bool
	calls         []bool
}

func (w *patchWorkspace) Inspect(context.Context, string) (*pb.WorkspaceSummary, error) {
	return &pb.WorkspaceSummary{Mode: w.mode, ManagedWorktree: w.managed, PatchPreview: "unrequested", PatchTruncated: true}, nil
}

func (w *patchWorkspace) Diff(ctx context.Context, _ string, include bool, limit int) (*pb.GetRunDiffResponse, error) {
	w.calls = append(w.calls, include)
	if _, ok := ctx.Deadline(); !ok || include && limit != maxWorkspacePatchInput || !include && limit != 0 {
		return nil, errors.New("invalid diff budget")
	}
	if include && w.fail {
		return nil, errors.New("failed to render patch")
	}
	return &pb.GetRunDiffResponse{Files: []*pb.ChangedFile{{Path: "main.go", Additions: 2}}, Patch: "+contents"}, nil
}

func TestWorkspacePatchGateAndStatsFallback(t *testing.T) {
	const tree = pb.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE
	for _, test := range []struct {
		name                                 string
		mode                                 pb.WorkspaceMode
		origin                               pb.RunOrigin
		requested, prepared, inspected, fail bool
		wantCalls                            []bool
	}{
		{"default off", tree, originRemote, false, true, true, false, []bool{false}},
		{"local run", tree, originLocal, true, true, true, false, []bool{false}},
		{"in place", localDir, originRemote, true, true, true, false, []bool{false}},
		{"ephemeral", pb.WorkspaceMode_WORKSPACE_MODE_EPHEMERAL, originRemote, true, true, true, false, []bool{false}},
		{"external", tree, originRemote, true, false, true, false, []bool{false}},
		{"ownership lost", tree, originRemote, true, true, false, false, []bool{false}},
		{"shadow", tree, originRemote, true, true, true, false, []bool{false}},
		{"patch error", tree, originRemote, true, true, true, true, []bool{true, false}},
	} {
		t.Run(test.name, func(t *testing.T) {
			w := &patchWorkspace{mode: test.mode, managed: test.inspected, fail: test.fail}
			ar := &activeRun{workspace: w, record: spi.RunRecord{Workdir: t.TempDir()}, redactor: NewRedactor(),
				origin: test.origin, includeWorkspacePatch: test.requested, prepared: spi.PreparedWorkspace{ManagedWT: test.prepared, ShadowGit: test.name == "shadow"},
				workspaceSummary: &pb.WorkspaceSummary{Mode: test.mode, ManagedWorktree: test.prepared}}
			ws := ar.inspectWorkspace(t.Context())
			if !slices.Equal(w.calls, test.wantCalls) || ws.GetDiffStats().GetAdditions() != 2 || ws.GetPatchPreview() != "" || ws.GetPatchTruncated() {
				t.Fatalf("calls %v, summary %v", w.calls, ws)
			}
		})
	}
}
