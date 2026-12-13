package app

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

type e2eBearerTransport string

func (t e2eBearerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	req = req.Clone(req.Context())
	req.Header.Set("Authorization", "Bearer "+string(t))
	return http.DefaultTransport.RoundTrip(req)
}

type e2eShadowDriver struct {
	mu      sync.Mutex
	onOpen  func(req spi.OpenRequest)
	servers map[string]*agentdv1.McpServerSpec
}

func (d *e2eShadowDriver) ID() string { return "shadow-test-driver" }
func (d *e2eShadowDriver) Family() agentdv1.ProtocolFamily {
	return agentdv1.ProtocolFamily_PROTOCOL_FAMILY_PLUGIN
}
func (d *e2eShadowDriver) Source() string { return "test" }
func (d *e2eShadowDriver) Probe(context.Context, agentdv1.ProbeLevel) (*agentdv1.RuntimeDescriptor, error) {
	return &agentdv1.RuntimeDescriptor{
		RuntimeId: d.ID(), Installed: true,
		Capabilities: &agentdv1.RuntimeCapabilities{SupportsMcpHttp: true},
	}, nil
}

func (d *e2eShadowDriver) OpenSession(_ context.Context, req spi.OpenRequest) (spi.RuntimeSession, error) {
	d.mu.Lock()
	if d.servers == nil {
		d.servers = make(map[string]*agentdv1.McpServerSpec)
	}
	for _, srv := range req.Spec.GetMcpServers() {
		if srv.GetName() == "agentd-host" {
			d.servers[req.Spec.GetRunId()] = proto.CloneOf(srv)
		}
	}
	hook := d.onOpen
	d.mu.Unlock()
	if hook != nil {
		hook(req)
	}
	return &e2eShadowSession{
		streamID: "stream-" + req.Spec.GetRunId(),
		events:   make(chan *agentdv1.RecordEnvelope, 8),
	}, nil
}

type e2eShadowSession struct {
	streamID string
	events   chan *agentdv1.RecordEnvelope
	once     sync.Once
}

func (s *e2eShadowSession) StreamID() string            { return s.streamID }
func (s *e2eShadowSession) NativeSessionHandle() string { return "handle-" + s.streamID }
func (s *e2eShadowSession) EffectiveCapabilities() *agentdv1.RuntimeCapabilities {
	return &agentdv1.RuntimeCapabilities{SupportsMcpHttp: true}
}
func (s *e2eShadowSession) Events() <-chan *agentdv1.RecordEnvelope { return s.events }
func (s *e2eShadowSession) Deliver(context.Context, string, *agentdv1.ActorRef, *agentdv1.DeliverInputCommand) (*agentdv1.CommandResult, error) {
	return &agentdv1.CommandResult{Accepted: true}, nil
}
func (s *e2eShadowSession) Abort(context.Context, string) error    { return nil }
func (s *e2eShadowSession) Withdraw(context.Context, string) error { return nil }
func (s *e2eShadowSession) AnswerInteraction(context.Context, *agentdv1.AnswerInteractionCommand) error {
	return nil
}
func (s *e2eShadowSession) Close(context.Context, bool) agentdv1.CleanupState {
	s.once.Do(func() { close(s.events) })
	return agentdv1.CleanupState_CLEANUP_STATE_CONFIRMED
}

func TestComposeShadowWorktreeBrokerAndMergeE2E(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	// Create a plain non-Git folder with a multi-section document.
	sourceDir := t.TempDir()
	initialPlan := "# Plan\n\n## Section 1\noriginal-one\n\n## Section 2\nshared-middle\n\n## Section 3\noriginal-three\n"
	if err := os.WriteFile(filepath.Join(sourceDir, "plan.md"), []byte(initialPlan), 0o644); err != nil {
		t.Fatal(err)
	}

	profileDir := t.TempDir()
	cfg := config.Config{
		Profile:           "shadow-e2e",
		DataDir:           profileDir,
		RuntimesDir:       filepath.Join(profileDir, "runtimes.d"),
		PluginsDir:        filepath.Join(profileDir, "plugins"),
		HooksDir:          filepath.Join(profileDir, "hooks.d"),
		MaxConcurrentRuns: 4,
	}
	application, err := Compose(ctx, cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		shutCtx, shutCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer shutCancel()
		_ = application.Kernel.Shutdown(shutCtx)
		application.Close()
	}()

	driver := &e2eShadowDriver{
		onOpen: func(req spi.OpenRequest) {
			planPath := filepath.Join(req.ResolvedWorkdir, "plan.md")
			raw, err := os.ReadFile(planPath)
			if err != nil {
				t.Errorf("read plan in %s: %v", req.ResolvedWorkdir, err)
				return
			}
			text := string(raw)
			switch req.Spec.GetRunId() {
			case "run-a":
				updated := strings.Replace(text, "original-one", "updated-by-a", 1)
				_ = os.WriteFile(planPath, []byte(updated), 0o644)
				_ = os.WriteFile(filepath.Join(req.ResolvedWorkdir, "a.txt"), []byte("from-a\n"), 0o644)
			case "run-b":
				updated := strings.Replace(text, "original-three", "updated-by-b", 1)
				_ = os.WriteFile(planPath, []byte(updated), 0o644)
				_ = os.WriteFile(filepath.Join(req.ResolvedWorkdir, "b.txt"), []byte("from-b\n"), 0o644)
			}
		},
	}
	application.Runtimes.MustRegister(driver)

	for _, runID := range []string{"run-a", "run-b"} {
		_, err := application.Kernel.StartRun(ctx, &agentdv1.RunSpec{
			RunId:           runID,
			RuntimeId:       driver.ID(),
			WorkspaceGroup:  "docs-parallel",
			AgentVisibility: agentdv1.AgentVisibility_AGENT_VISIBILITY_SIBLINGS_READONLY,
			Workspace: &agentdv1.WorkspaceSpec{
				Mode:           agentdv1.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE,
				LocalPath:      sourceDir,
				AllowShadowGit: true,
				ShadowBaseId:   "batch-1",
			},
		}, 0)
		if err != nil {
			t.Fatalf("StartRun(%s): %v", runID, err)
		}
	}

	// Verify run-b received the live agentd-host MCP broker and can inspect run-a's sibling diff.
	driver.mu.Lock()
	brokerSpec := driver.servers["run-b"]
	driver.mu.Unlock()
	if brokerSpec == nil || brokerSpec.GetEndpoint() == "" || brokerSpec.GetBearerToken() == "" || !brokerSpec.GetOptional() {
		t.Fatalf("expected optional agentd-host MCP spec for run-b, got %v", brokerSpec)
	}
	mcpClient := mcp.NewClient(&mcp.Implementation{Name: "e2e-test", Version: "1"}, nil)
	mcpSession, err := mcpClient.Connect(ctx, &mcp.StreamableClientTransport{
		Endpoint:   brokerSpec.GetEndpoint(),
		MaxRetries: -1,
		HTTPClient: &http.Client{Transport: e2eBearerTransport(brokerSpec.GetBearerToken())},
	}, nil)
	if err != nil {
		t.Fatalf("connect run-b host MCP broker: %v", err)
	}
	defer mcpSession.Close()

	sibRes, err := mcpSession.CallTool(ctx, &mcp.CallToolParams{Name: "agentd_list_siblings", Arguments: map[string]any{}})
	if err != nil || sibRes.IsError || len(sibRes.Content) == 0 {
		t.Fatalf("agentd_list_siblings failed: %v, res=%v", err, sibRes)
	}
	var siblings agentdv1.ListSiblingRunsResponse
	if err := protojson.Unmarshal([]byte(sibRes.Content[0].(*mcp.TextContent).Text), &siblings); err != nil {
		t.Fatalf("unmarshal siblings: %v", err)
	}
	if len(siblings.GetSiblings()) != 1 || siblings.GetSiblings()[0].GetRunId() != "run-a" {
		t.Fatalf("expected sibling run-a, got %v", siblings.GetSiblings())
	}

	diffRes, err := mcpSession.CallTool(ctx, &mcp.CallToolParams{
		Name:      "agentd_sibling_diff",
		Arguments: map[string]any{"target_run_id": "run-a", "include_patch": true},
	})
	if err != nil || diffRes.IsError || len(diffRes.Content) == 0 {
		t.Fatalf("agentd_sibling_diff failed: %v, res=%v", err, diffRes)
	}
	var diff agentdv1.GetRunDiffResponse
	if err := protojson.Unmarshal([]byte(diffRes.Content[0].(*mcp.TextContent).Text), &diff); err != nil {
		t.Fatalf("unmarshal diff: %v", err)
	}
	if !diff.GetShadowGit() || !diff.GetDirty() || !strings.Contains(diff.GetPatch(), "updated-by-a") {
		t.Fatalf("unexpected sibling diff for run-a: shadow=%t, dirty=%t, patch bytes=%d",
			diff.GetShadowGit(), diff.GetDirty(), len(diff.GetPatch()))
	}

	// Perform 3-way merge of both shadow worktrees and apply cleanly back to original non-Git directory.
	merged, err := application.Kernel.CheckMergeWorkspaces(ctx, &agentdv1.CheckMergeWorkspacesRequest{
		RunIds:           []string{"run-a", "run-b"},
		ApplyToLocalPath: true,
	})
	if err != nil {
		t.Fatalf("CheckMergeWorkspaces: %v", err)
	}
	if !merged.GetClean() || !merged.GetApplied() || merged.GetMergedTreeSha() == "" {
		t.Fatalf("expected clean applied 3-way shadow merge, got %v", merged)
	}

	gotPlan, err := os.ReadFile(filepath.Join(sourceDir, "plan.md"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(gotPlan), "updated-by-a") || !strings.Contains(string(gotPlan), "updated-by-b") {
		t.Fatalf("merged plan.md missing parallel edits:\n%s", string(gotPlan))
	}
	for _, extra := range []string{"a.txt", "b.txt"} {
		if _, err := os.Stat(filepath.Join(sourceDir, extra)); err != nil {
			t.Fatalf("expected applied file %s in source dir: %v", extra, err)
		}
	}
	if _, err := os.Stat(filepath.Join(sourceDir, ".git")); !os.IsNotExist(err) {
		t.Fatalf("original non-Git directory MUST NOT contain .git, stat err=%v", err)
	}
}
