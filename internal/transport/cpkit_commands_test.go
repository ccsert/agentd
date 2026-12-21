package transport_test

import (
	"context"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/cpkit"
)

type compactingTunnelDriver struct {
	sessions chan *compactingTunnelSession
}

func (*compactingTunnelDriver) ID() string { return "compact-runtime" }
func (*compactingTunnelDriver) Family() pb.ProtocolFamily {
	return pb.ProtocolFamily_PROTOCOL_FAMILY_PLUGIN
}
func (*compactingTunnelDriver) Source() string { return "test" }
func (d *compactingTunnelDriver) Probe(context.Context, pb.ProbeLevel) (*pb.RuntimeDescriptor, error) {
	return &pb.RuntimeDescriptor{RuntimeId: d.ID(), Installed: true}, nil
}
func (d *compactingTunnelDriver) OpenSession(_ context.Context, req spi.OpenRequest) (spi.RuntimeSession, error) {
	s := &compactingTunnelSession{
		tunnelSession: tunnelSession{runID: req.Spec.GetRunId(), events: make(chan *pb.RecordEnvelope, 64)},
	}
	d.sessions <- s
	return s, nil
}

type compactingTunnelSession struct {
	tunnelSession
	mu           sync.Mutex
	withdrawn    []string
	compactCmdID string
	compactInstr string
}

func (s *compactingTunnelSession) Withdraw(_ context.Context, inputID string) error {
	s.mu.Lock()
	s.withdrawn = append(s.withdrawn, inputID)
	s.mu.Unlock()
	return nil
}

func (s *compactingTunnelSession) Compact(_ context.Context, commandID, instructions string) (*pb.CommandResult, error) {
	s.mu.Lock()
	s.compactCmdID = commandID
	s.compactInstr = instructions
	s.mu.Unlock()
	return &pb.CommandResult{
		Accepted:       true,
		DeliveryStatus: pb.DeliveryStatus_DELIVERY_STATUS_STARTED,
	}, nil
}

func kitTunnelWithSetup(t *testing.T, register func(*core.Kernel), providers ...spi.WorkspaceProvider) (*cpkit.Kit, *core.Kernel, *tunnelDriver) {
	t.Helper()
	kit, err := cpkit.New(cpkit.Config{Authorize: func(_ context.Context, machine, header string) bool {
		return machine == "configured-machine" && header == "Bearer test-token"
	}})
	if err != nil {
		t.Fatal(err)
	}
	_, handler := kit.Handler()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	tunnel, kernel, _, driver := tunnelFixture(t, server.URL, providers...)
	if register != nil {
		register(kernel)
	}
	runTunnel(t, tunnel)
	return kit, kernel, driver
}

func TestControlPlaneKitWithdrawAndCompactPolling(t *testing.T) {
	compactDriver := &compactingTunnelDriver{sessions: make(chan *compactingTunnelSession, 4)}
	kit, _, plainDriver := kitTunnelWithSetup(t, func(k *core.Kernel) {
		k.Runtimes().MustRegister(compactDriver)
	})
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	actor := &pb.ActorRef{ActorId: "operator"}

	runID, err := kit.StartRun(&pb.RunSpec{RunId: "kit-cmd-supported", RuntimeId: compactDriver.ID()}, "")
	if err != nil {
		t.Fatal(err)
	}
	sess := receive(t, compactDriver.sessions)

	withdrawRes, err := kit.WithdrawInput(ctx, runID, "cmd-withdraw-1", actor, "in-42")
	if err != nil || !withdrawRes.GetAccepted() {
		t.Fatalf("WithdrawInput = %v, err = %v", withdrawRes, err)
	}
	compactRes, err := kit.CompactSession(ctx, runID, "cmd-compact-1", actor, "preserve decisions")
	if err != nil || !compactRes.GetAccepted() || compactRes.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_STARTED {
		t.Fatalf("CompactSession = %v, err = %v", compactRes, err)
	}
	sess.mu.Lock()
	gotWithdrawn := append([]string(nil), sess.withdrawn...)
	gotCmdID, gotInstr := sess.compactCmdID, sess.compactInstr
	sess.mu.Unlock()
	if len(gotWithdrawn) != 1 || gotWithdrawn[0] != "in-42" || gotCmdID != "cmd-compact-1" || gotInstr != "preserve decisions" {
		t.Fatalf("driver saw withdrawn=%v compact=(%q, %q)", gotWithdrawn, gotCmdID, gotInstr)
	}
	sess.succeed()
	if err := kit.WatchRun(ctx, runID, cpkit.Callbacks{}); err != nil {
		t.Fatal(err)
	}

	plainRunID, err := kit.StartRun(&pb.RunSpec{RunId: "kit-cmd-unsupported", RuntimeId: plainDriver.ID()}, "")
	if err != nil {
		t.Fatal(err)
	}
	plainSess := receive(t, plainDriver.sessions)
	unsupported, err := kit.CompactSession(ctx, plainRunID, "cmd-compact-unsupported", actor, "shrink")
	if err != nil || unsupported.GetAccepted() ||
		unsupported.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED ||
		unsupported.GetFailure().GetCode() != pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION {
		t.Fatalf("unsupported CompactSession = %v, err = %v", unsupported, err)
	}
	plainSess.succeed()
	if err := kit.WatchRun(ctx, plainRunID, cpkit.Callbacks{}); err != nil {
		t.Fatal(err)
	}
}

type managedPatchWorkspace struct {
	root  string
	patch string
}

func (*managedPatchWorkspace) Name() string        { return "test_managed_worktree" }
func (*managedPatchWorkspace) Mode() pb.WorkspaceMode {
	return pb.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE
}
func (w *managedPatchWorkspace) Prepare(_ context.Context, sessionID string, _ *pb.WorkspaceSpec) (spi.PreparedWorkspace, error) {
	return spi.PreparedWorkspace{
		Path:      filepath.Join(w.root, sessionID),
		Driver:    w.Name(),
		Branch:    "run-branch",
		BaseSHA:   "base-sha",
		HeadSHA:   "head-sha",
		ManagedWT: true,
	}, nil
}
func (*managedPatchWorkspace) Cleanup(context.Context, string, spi.PreparedWorkspace) error {
	return nil
}
func (w *managedPatchWorkspace) Inspect(context.Context, string) (*pb.WorkspaceSummary, error) {
	return &pb.WorkspaceSummary{
		Mode:            w.Mode(),
		Driver:          w.Name(),
		CheckoutBranch:  "run-branch",
		HeadSha:         "head-sha",
		BaseSha:         "base-sha",
		ManagedWorktree: true,
	}, nil
}
func (w *managedPatchWorkspace) Diff(_ context.Context, _ string, includePatch bool, _ int) (*pb.GetRunDiffResponse, error) {
	resp := &pb.GetRunDiffResponse{
		WorkspaceDriver: w.Name(),
		Dirty:           true,
		Files:           []*pb.ChangedFile{{Path: "src/app.go", Status: "M", Additions: 1}},
	}
	if includePatch {
		resp.Patch = w.patch
	}
	return resp, nil
}

func TestControlPlaneKitRemoteRunPatchPreview(t *testing.T) {
	const secret = "fixture-patch-secret-value"
	ws := &managedPatchWorkspace{
		root:  t.TempDir(),
		patch: "+hello " + secret + "\n",
	}
	kit, kernel, driver := kitTunnelWithSetup(t, nil, ws)
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()

	for _, tc := range []struct {
		runID        string
		includePatch bool
		wantPatch    string
	}{
		{runID: "kit-patch-enabled", includePatch: true, wantPatch: "+hello [REDACTED]\n"},
		{runID: "kit-patch-disabled", includePatch: false, wantPatch: ""},
	} {
		t.Run(tc.runID, func(t *testing.T) {
			id, err := kit.StartRun(&pb.RunSpec{
				RunId:                 tc.runID,
				SessionId:             tc.runID + "-session",
				RuntimeId:             driver.ID(),
				IncludeWorkspacePatch: tc.includePatch,
				RunCredentials:        map[string]string{"token": secret},
				Workspace: &pb.WorkspaceSpec{
					Mode:    pb.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE,
					RepoUrl: "https://example.test/repo.git",
				},
			}, "")
			if err != nil {
				t.Fatal(err)
			}
			sess := receive(t, driver.sessions)
			sess.succeed()
			var got *pb.CompleteRunRequest
			if err := kit.WatchRun(ctx, id, cpkit.Callbacks{
				OnComplete: func(report *pb.CompleteRunRequest) error {
					got = report
					return nil
				},
			}); err != nil {
				t.Fatal(err)
			}
			summary := got.GetWorkspaceSummary()
			if summary.GetPatchPreview() != tc.wantPatch || summary.GetPatchTruncated() {
				t.Fatalf("CompleteRun workspace summary patch = (%q, truncated=%t), want (%q, false)",
					summary.GetPatchPreview(), summary.GetPatchTruncated(), tc.wantPatch)
			}
			if summary.GetDiffStats().GetFilesChanged() != 1 {
				t.Fatalf("expected diff stats files_changed=1, got %v", summary.GetDiffStats())
			}
			if strings.Contains(got.String(), secret) {
				t.Fatalf("raw secret leaked in CompleteRunRequest")
			}
			// By protocol contract, patch preview must not enter PushEvents or local run metadata.
			events, _, _, err := kit.ReadRunEvents(id, 0, 200)
			if err != nil {
				t.Fatal(err)
			}
			for _, rec := range events {
				if strings.Contains(rec.String(), "hello") || strings.Contains(rec.String(), secret) {
					t.Fatalf("patch leaked into PushEvents stream: %v", rec)
				}
			}
			localRun, err := kernel.GetRun(ctx, id)
			if err != nil {
				t.Fatal(err)
			}
			if localRun.GetWorkspaceSummary().GetPatchPreview() != "" || localRun.GetWorkspaceSummary().GetPatchTruncated() {
				t.Fatalf("patch leaked into local run metadata: %v", localRun.GetWorkspaceSummary())
			}
		})
	}
}
