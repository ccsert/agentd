package core_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"agentd.dev/agentd/internal/core"
	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

const (
	siblingRead  = pb.AgentVisibility_AGENT_VISIBILITY_SIBLINGS_READONLY
	siblingWrite = pb.AgentVisibility_AGENT_VISIBILITY_SIBLINGS_COLLABORATE
)

type brokerFixture struct {
	closed chan struct{}
	fail   bool
}

func (b *brokerFixture) Open(context.Context, string, string, pb.AgentVisibility, spi.AgentContextProvider) (spi.AgentBrokerSession, error) {
	if b.fail {
		return b, errors.New("broker failed")
	}
	return b, nil
}

func (*brokerFixture) MCPServer() *pb.McpServerSpec {
	return &pb.McpServerSpec{Name: "fixture", BearerToken: "private-broker-fixture-token"}
}

func (b *brokerFixture) Close(context.Context) error { close(b.closed); return nil }

type visibilityWorkspace struct {
	hybridWorkspace
	patch string
}

func (visibilityWorkspace) Name() string { return "visibility-fixture" }
func (w visibilityWorkspace) Prepare(context.Context, string, *pb.WorkspaceSpec) (spi.PreparedWorkspace, error) {
	return spi.PreparedWorkspace{Path: "/isolated", Driver: w.Name(), BaseSHA: "base", ShadowGit: true}, nil
}
func (visibilityWorkspace) Inspect(context.Context, string) (*pb.WorkspaceSummary, error) {
	return &pb.WorkspaceSummary{HeadSha: "final-head"}, nil
}
func (w visibilityWorkspace) Diff(_ context.Context, _ string, include bool, limit int) (*pb.GetRunDiffResponse, error) {
	result := &pb.GetRunDiffResponse{Files: []*pb.ChangedFile{{Path: w.patch}}}
	if include {
		result.Patch, result.PatchTruncated = w.patch[:min(len(w.patch), limit)], len(w.patch) > limit
	}
	return result, nil
}
func (visibilityWorkspace) CheckMerge(_ context.Context, paths []string, ref string, apply bool) (*pb.CheckMergeWorkspacesResponse, error) {
	return &pb.CheckMergeWorkspacesResponse{Clean: len(paths) == 2, MergedTreeSha: ref, Applied: apply}, nil
}

func TestRunVisibilityScopeLifecycleAndRedaction(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	const bearer = "private-broker-fixture-token"
	var token string
	driver := &hybridDriver{open: func(req spi.OpenRequest, session *hybridSession) {
		token = req.Spec.GetRunCredentials()["AGENTD_RUN_TOKEN"]
		if req.Spec.GetWorkspace() != nil || req.Spec.GetRunCredentials()["AGENTD_ENDPOINT"] != "unix:///daemon" ||
			req.Spec.GetRunCredentials()["AGENTD_RUN_ID"] != "caller" || req.Spec.GetRunCredentials()["AGENTD_WORKSPACE_GROUP"] != "group" {
			t.Errorf("unexpected driver scope")
		}
		session.events <- semantic(text, token+" "+bearer)
	}}
	k, _ := hybridFixture(t, driver, nil)
	broker := &brokerFixture{closed: make(chan struct{})}
	k.WithAgentBroker(broker).WithLocalEndpoint("unix:///daemon").WithLocalAuthEnabled(true)
	started, err := k.StartRun(ctx, &pb.RunSpec{RunId: "caller", RuntimeId: driver.ID(), WorkspaceGroup: "group", AgentVisibility: siblingRead}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if scope, ok := k.ValidateScopedToken(token); !ok || len(token) != 64 || scope.RunID != "caller" || scope.Visibility != siblingRead {
		t.Fatal("invalid minted scope")
	}
	waitForAssistantText(t, k, started.GetStreamId(), "[REDACTED] [REDACTED]")
	if err := k.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if _, ok := k.ValidateScopedToken(token); ok {
		t.Fatal("token survived shutdown")
	}
	select {
	case <-broker.closed:
	default:
		t.Fatal("broker survived shutdown")
	}
}

func TestVisibilityRollbackAfterBrokerOpen(t *testing.T) {
	for _, brokerFails := range []bool{true, false} {
		t.Run(map[bool]string{true: "broker", false: "driver"}[brokerFails], func(t *testing.T) {
			st := openRecoveryStore(t, t.TempDir()+"/visibility.db")
			driver := &failingVisibilityDriver{}
			k := newHybridKernel(t, st, nil, driver)
			broker := &brokerFixture{closed: make(chan struct{}), fail: brokerFails}
			k.WithAgentBroker(broker)
			_, err := k.StartRun(t.Context(), &pb.RunSpec{RuntimeId: driver.ID(), WorkspaceGroup: "group", AgentVisibility: siblingRead}, 0)
			if err == nil {
				t.Fatal("expected open failure")
			}
			if !brokerFails && (driver.token == "" || strings.Contains(err.Error(), driver.token)) {
				t.Fatal("driver error exposed token")
			}
			if _, ok := k.ValidateScopedToken(driver.token); ok {
				t.Fatal("rollback retained token")
			}
			select {
			case <-broker.closed:
			default:
				t.Fatal("rollback retained broker")
			}
		})
	}
}

type failingVisibilityDriver struct {
	fakeDriver
	token string
}

func (d *failingVisibilityDriver) OpenSession(_ context.Context, req spi.OpenRequest) (spi.RuntimeSession, error) {
	d.token = req.Spec.GetRunCredentials()["AGENTD_RUN_TOKEN"]
	return nil, errors.New("open failed: " + d.token)
}

func TestSiblingOperationsAndPolicy(t *testing.T) {
	ctx := t.Context()
	driver := &hybridDriver{}
	k, st := hybridFixture(t, driver, nil)
	k.Workspaces().MustRegister(visibilityWorkspace{hybridWorkspace: hybridWorkspace{mode: docker}, patch: "token=secret-fixture"})
	start := func(id, group string, visibility pb.AgentVisibility) {
		t.Helper()
		_, err := k.StartRun(ctx, &pb.RunSpec{RunId: id, RuntimeId: driver.ID(), WorkspaceGroup: group,
			AgentVisibility: visibility, Workspace: &pb.WorkspaceSpec{Mode: docker, PluginDriver: "visibility-fixture"},
			RunCredentials: map[string]string{"SECRET": "secret-fixture"}}, 0)
		if err != nil {
			t.Fatal(err)
		}
	}
	start("caller", "group", siblingWrite)
	start("peer", "group", siblingRead)
	start("outside", "other", siblingRead)
	_, err := k.MessageSibling(ctx, "caller", "peer", "message", "hi")
	requirePolicyRejected(t, err)
	if err := st.UpdateRunCollaboration(ctx, "peer", shared); err != nil {
		t.Fatal(err)
	}
	result, err := k.MessageSibling(ctx, "caller", "peer", "message", "hi")
	if err != nil || !result.GetAccepted() {
		t.Fatalf("message: %v, %v", result, err)
	}
	_, err = k.MessageSibling(ctx, "peer", "caller", "denied", "hi")
	requirePolicyRejected(t, err)
	_, err = k.ReadSiblingTail(ctx, "caller", "outside", 1)
	requirePolicyRejected(t, err)
	_, err = k.SiblingDiff(ctx, "caller", "outside", false, 0)
	requirePolicyRejected(t, err)
	siblings, err := k.ListSiblings(ctx, "caller", 1)
	if err != nil || len(siblings.GetSiblings()) != 1 || siblings.GetSiblings()[0].GetRunId() != "peer" {
		t.Fatalf("siblings: %v / %v", siblings, err)
	}
	diff, err := k.SiblingDiff(ctx, "caller", "peer", true, 12)
	if err != nil || !diff.GetShadowGit() || diff.GetBaseSha() != "base" || !diff.GetPatchTruncated() ||
		strings.Contains(diff.String(), "secret") {
		t.Fatalf("diff: %v / %v", diff, err)
	}
	merge, err := k.CheckMergeWorkspaces(ctx, &pb.CheckMergeWorkspacesRequest{RunIds: []string{"caller", "peer"}, TargetBaseRef: "base", ApplyToLocalPath: true})
	if err != nil || !merge.GetClean() || !merge.GetApplied() {
		t.Fatalf("merge: %v / %v", merge, err)
	}
	_, err = k.CheckMergeWorkspaces(ctx, &pb.CheckMergeWorkspacesRequest{RunIds: []string{"caller", "caller"}})
	if !errors.Is(err, core.ErrInvalidSessionRequest) {
		t.Fatalf("duplicate IDs: %v", err)
	}
	if _, err := k.CancelRun(ctx, "peer", "finish-peer", "done", true); err != nil {
		t.Fatal(err)
	}
	_, err = k.SiblingDiff(ctx, "caller", "peer", true, 64)
	requirePolicyRejected(t, err)
	if diff, err := k.SiblingDiff(ctx, "caller", "peer", false, 0); err != nil || diff.GetPatch() != "" {
		t.Fatalf("historical stat-only diff: %v / %v", diff, err)
	}
	_, err = k.StartRun(ctx, &pb.RunSpec{RuntimeId: driver.ID(), AgentVisibility: siblingRead}, 0)
	requirePolicyRejected(t, err)
	if err := k.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	peer, err := k.GetRunSummary(ctx, "peer")
	if ws := peer.GetWorkspaceSummary(); err != nil || !ws.GetShadowGit() || ws.GetBaseSha() != "base" || ws.GetHeadSha() != "final-head" {
		t.Fatalf("terminal workspace: %v / %v", peer, err)
	}
}

func TestAgentVisibilityGuardrail(t *testing.T) {
	driver := &hybridDriver{}
	k, _ := hybridFixture(t, driver, nil)
	k.SetHybridPolicy(core.HybridPolicy{Profile: "test"})
	err := k.ApplyCapabilityBundle(t.Context(), &pb.CapabilityBundle{
		BundleVersion: "visibility-1",
		Policy:        &pb.PolicyGuardrails{MaxAgentVisibility: siblingRead},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, visibility := range []pb.AgentVisibility{siblingWrite, 99, -1} {
		_, err := k.StartRun(t.Context(), &pb.RunSpec{RuntimeId: driver.ID(), WorkspaceGroup: "group", AgentVisibility: visibility}, 0)
		requirePolicyRejected(t, err)
	}
	for _, visibility := range []pb.AgentVisibility{0, siblingRead} {
		started, err := k.StartRun(t.Context(), &pb.RunSpec{RuntimeId: driver.ID(), WorkspaceGroup: "group", AgentVisibility: visibility}, 0)
		if err != nil {
			t.Fatal(err)
		}
		run, err := k.GetRunSummary(t.Context(), started.GetRunId())
		if err != nil || run.GetAgentVisibility() != max(visibility, pb.AgentVisibility_AGENT_VISIBILITY_OFF) {
			t.Fatalf("readback: %v / %v", run, err)
		}
	}
}
