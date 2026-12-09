package cli_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"agentd.dev/agentd/internal/cli"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type hybridDaemon struct {
	mockDaemon
	list         func(*agentdv1.ListRunsRequest) *agentdv1.ListRunsResponse
	share        func(*agentdv1.SetRunCollaborationRequest) *agentdv1.SetRunCollaborationResponse
	capabilities *agentdv1.GetEffectiveCapabilitiesResponse
	watch        func(context.Context, *connect.ServerStream[agentdv1.WatchDaemonEventsResponse]) error
	compact      func(*agentdv1.CompactRunRequest) *agentdv1.CommandResult
}

func (s *hybridDaemon) ListRuns(_ context.Context, req *connect.Request[agentdv1.ListRunsRequest]) (*connect.Response[agentdv1.ListRunsResponse], error) {
	return connect.NewResponse(s.list(req.Msg)), nil
}

func (s *hybridDaemon) SetRunCollaboration(_ context.Context, req *connect.Request[agentdv1.SetRunCollaborationRequest]) (*connect.Response[agentdv1.SetRunCollaborationResponse], error) {
	return connect.NewResponse(s.share(req.Msg)), nil
}

func (s *hybridDaemon) GetEffectiveCapabilities(context.Context, *connect.Request[agentdv1.GetEffectiveCapabilitiesRequest]) (*connect.Response[agentdv1.GetEffectiveCapabilitiesResponse], error) {
	return connect.NewResponse(s.capabilities), nil
}

func (s *hybridDaemon) WatchDaemonEvents(ctx context.Context, _ *connect.Request[agentdv1.WatchDaemonEventsRequest], stream *connect.ServerStream[agentdv1.WatchDaemonEventsResponse]) error {
	return s.watch(ctx, stream)
}

func (s *hybridDaemon) CompactRun(_ context.Context, req *connect.Request[agentdv1.CompactRunRequest]) (*connect.Response[agentdv1.CompactRunResponse], error) {
	return connect.NewResponse(&agentdv1.CompactRunResponse{Result: s.compact(req.Msg)}), nil
}

func TestCompactRun(t *testing.T) {
	for _, tc := range []struct {
		name      string
		json      bool
		rejected  bool
		commandID string
	}{
		{name: "human receipt"},
		{name: "json receipt", json: true, commandID: "explicit"},
		{name: "unsupported human receipt", rejected: true},
		{name: "unsupported json receipt", rejected: true, json: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			receipts := make(chan *agentdv1.CommandResult, 1)
			addr := serveCLI(t, &hybridDaemon{compact: func(req *agentdv1.CompactRunRequest) *agentdv1.CommandResult {
				if req.GetRunId() != "run-1" || req.GetInstructions() != "keep decisions" {
					t.Errorf("unexpected compact request: %v", req)
				}
				if tc.commandID == "" {
					assertUUIDv7(t, req.GetCommandId())
				} else if req.GetCommandId() != tc.commandID {
					t.Errorf("command ID = %q, want %q", req.GetCommandId(), tc.commandID)
				}
				result := &agentdv1.CommandResult{
					CommandId: req.GetCommandId(), RunId: req.GetRunId(), Accepted: !tc.rejected,
					DeliveryStatus: agentdv1.DeliveryStatus_DELIVERY_STATUS_STARTED,
				}
				if tc.rejected {
					result.DeliveryStatus = agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED
					result.Failure = &agentdv1.FailureDetail{
						Code: agentdv1.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, Message: "runtime lacks native compaction",
					}
				}
				receipts <- result
				return result
			}})
			args := []string{"compact", "run-1", "--instructions", "keep decisions", fmt.Sprintf("--json=%t", tc.json)}
			if tc.commandID != "" {
				args = append(args, "--command-id", tc.commandID)
			}
			out, _, err := execCLI(t, addr, nil, args...)
			if tc.rejected {
				if err == nil {
					t.Fatal("unsupported compaction must fail")
				}
				mustContain(t, err.Error(), "REJECTED_UNSUPPORTED", "FAILURE_CODE_UNSUPPORTED_OPTION", "runtime lacks native compaction")
			} else if err != nil {
				t.Fatal(err)
			}
			select {
			case result := <-receipts:
				if tc.json {
					assertHybridJSON(t, out, &agentdv1.CommandResult{}, result)
				} else {
					mustContain(t, out, fmt.Sprintf("accepted=%t", !tc.rejected), "command_id="+result.GetCommandId())
					if tc.rejected {
						mustContain(t, out, "status=REJECTED_UNSUPPORTED", "runtime lacks native compaction")
					} else {
						mustContain(t, out, "status=STARTED")
					}
				}
			default:
				t.Fatal("no CompactRun RPC received")
			}
		})
	}
}

func TestCompactRunUnimplemented(t *testing.T) {
	addr := serveCLI(t, &mockDaemon{})
	out, _, err := execCLI(t, addr, nil, "compact", "run-1")
	if connect.CodeOf(err) != connect.CodeUnimplemented || out != "" {
		t.Fatalf("compact output = %q, error = %v", out, err)
	}
	mustContain(t, err.Error(), "compact run")
}

func TestRunsList(t *testing.T) {
	page := &agentdv1.ListRunsResponse{
		Runs: []*agentdv1.RunSummary{
			{
				RunId: "run-1", SessionId: "session-1", RuntimeId: "example", LatestSeq: 24,
				Origin:            agentdv1.RunOrigin_RUN_ORIGIN_LOCAL,
				CollaborationMode: agentdv1.CollaborationMode_COLLABORATION_MODE_SHARED,
				LocalSyncMode:     agentdv1.LocalSyncMode_LOCAL_SYNC_MODE_FULL_REDACTED,
				State:             agentdv1.RunState_RUN_STATE_RUNNING,
			},
		},
		NextCursor: "opaque-next",
	}
	tests := []struct {
		name string
		args []string
		req  *agentdv1.ListRunsRequest
		resp *agentdv1.ListRunsResponse
		json bool
	}{
		{
			name: "direct with filters",
			args: []string{"runs", "--origin", "local", "--state", "running,succeeded", "--state", "waiting_interaction", "--session", "session-1", "--limit", "5"},
			req: &agentdv1.ListRunsRequest{
				Origin: agentdv1.RunOrigin_RUN_ORIGIN_LOCAL, SessionId: "session-1", Limit: 5,
				States: []agentdv1.RunState{
					agentdv1.RunState_RUN_STATE_RUNNING, agentdv1.RunState_RUN_STATE_SUCCEEDED, agentdv1.RunState_RUN_STATE_WAITING_INTERACTION,
				},
			},
			resp: page,
		},
		{
			name: "list uses default limit",
			args: []string{"runs", "list"},
			req:  &agentdv1.ListRunsRequest{Limit: 20},
			resp: &agentdv1.ListRunsResponse{},
		},
		{
			name: "list with cursor and JSON",
			args: []string{"runs", "--origin", "control_plane", "list", "--cursor", "opaque-prev", "--json"},
			req:  &agentdv1.ListRunsRequest{Origin: agentdv1.RunOrigin_RUN_ORIGIN_CONTROL_PLANE, Limit: 20, Cursor: "opaque-prev"},
			resp: page,
			json: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			addr := serveCLI(t, &hybridDaemon{list: func(req *agentdv1.ListRunsRequest) *agentdv1.ListRunsResponse {
				if !proto.Equal(req, tc.req) {
					t.Errorf("list request = %v, want %v", req, tc.req)
				}
				return tc.resp
			}})
			out, _, err := execCLI(t, addr, nil, tc.args...)
			if err != nil {
				t.Fatal(err)
			}
			if tc.json {
				assertHybridJSON(t, out, &agentdv1.ListRunsResponse{}, tc.resp)
				return
			}
			lines := strings.Split(strings.TrimSpace(out), "\n")
			wantHeader := strings.Fields("RUN_ID SESSION_ID RUNTIME ORIGIN COLLAB SYNC STATE SEQ")
			if !slices.Equal(strings.Fields(lines[0]), wantHeader) {
				t.Fatalf("table header: %q", out)
			}
			if len(tc.resp.GetRuns()) == 0 {
				if len(lines) != 1 {
					t.Fatalf("unexpected output for an empty page: %q", out)
				}
				return
			}
			wantRow := strings.Fields("run-1 session-1 example local shared full_redacted running 24")
			if len(lines) != 3 || !slices.Equal(strings.Fields(lines[1]), wantRow) || lines[2] != "Next cursor: opaque-next" {
				t.Fatalf("table and next cursor: %q", out)
			}
		})
	}
}

func TestShare(t *testing.T) {
	shared := agentdv1.CollaborationMode_COLLABORATION_MODE_SHARED
	local := agentdv1.CollaborationMode_COLLABORATION_MODE_LOCAL_ONLY
	for _, tc := range []struct {
		name  string
		flags []string
		mode  agentdv1.CollaborationMode
		want  string
	}{
		{"default", nil, shared, "shared"},
		{"on", []string{"--on"}, shared, "shared"},
		{"explicit shared", []string{"--mode", "shared"}, shared, "shared"},
		{"off", []string{"--off"}, local, "local_only"},
		{"explicit local only", []string{"--mode", "local_only", "--json"}, local, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resp := &agentdv1.SetRunCollaborationResponse{Run: &agentdv1.RunSummary{RunId: "run-1", CollaborationMode: tc.mode}}
			addr := serveCLI(t, &hybridDaemon{share: func(req *agentdv1.SetRunCollaborationRequest) *agentdv1.SetRunCollaborationResponse {
				if req.GetRunId() != "run-1" || req.GetCollaborationMode() != tc.mode {
					t.Errorf("share request: %v", req)
				}
				return resp
			}})
			out, _, err := execCLI(t, addr, nil, append([]string{"share", "run-1"}, tc.flags...)...)
			if err != nil {
				t.Fatal(err)
			}
			if tc.want == "" {
				assertHybridJSON(t, out, &agentdv1.SetRunCollaborationResponse{}, resp)
			} else if want := "run_id=run-1 collaboration=" + tc.want + "\n"; out != want {
				t.Fatalf("share output = %q, want %q", out, want)
			}
		})
	}
}

func TestHybridRejectsInvalidFlagsBeforeRPC(t *testing.T) {
	for _, tc := range []struct {
		args []string
		want []string
	}{
		{[]string{"runs", "--limit", "0"}, []string{"--limit", "greater than zero"}},
		{[]string{"runs", "--origin", "external"}, []string{"invalid --origin", "local", "control_plane"}},
		{[]string{"runs", "list", "--state", "running,missing"}, []string{"invalid --state", "missing", "cancelled"}},
		{[]string{"runs", "--state="}, []string{"--state requires at least one run state"}},
		{[]string{"share", "run-1", "--mode", "public"}, []string{"invalid --mode", "local_only", "shared"}},
		{[]string{"share", "run-1", "--on", "--off"}, []string{"none of the others", "on", "off"}},
		{[]string{"share", "run-1", "--mode", "shared", "--off"}, []string{"none of the others", "mode", "off"}},
		{[]string{"run", "hello", "--runtime", "example", "--collaboration="}, []string{"invalid --collaboration", "local_only", "shared"}},
		{[]string{"run", "hello", "--runtime", "example", "--sync-mode", "full"}, []string{"invalid --sync-mode", "off", "metadata_usage", "full_redacted"}},
		{[]string{"run", "hello", "--runtime", "example", "--docker-image", "alpine", "--repo-url", "file:///repo"}, []string{"--docker-image", "--repo-url", "mutually exclusive"}},
		{[]string{"run", "hello", "--runtime", "example", "--docker-network", "bridge"}, []string{"--docker-network", "require --docker-image"}},
		{[]string{"run", "hello", "--runtime", "example", "--docker-workdir", "/code"}, []string{"--docker-workdir", "require --docker-image"}},
		{[]string{"run", "hello", "--runtime", "example", "--docker-image", "alpine", "--branch", "main"}, []string{"--branch", "require --repo-url"}},
		{[]string{"run", "hello", "--runtime", "example", "--workspace-plugin", "sandbox", "--docker-image", "alpine"}, []string{"mutually exclusive"}},
		{[]string{"run", "hello", "--runtime", "example", "--workspace-plugin", "sandbox", "--repo-url", "file:///repo"}, []string{"mutually exclusive"}},
		{[]string{"run", "hello", "--runtime", "example", "--workspace-plugin", "sandbox", "--workspace-opt", " =value"}, []string{"non-blank key"}},
		{[]string{"run", "hello", "--runtime", "example", "--workspace-plugin", "sandbox", "--workspace-opt", "broken"}, []string{"invalid --workspace-opt"}},
		{[]string{"run", "hello", "--runtime", "example", "--workspace-opt", "a=b"}, []string{"requires --workspace-plugin"}},
		{[]string{"run", "--runtime", "example", "--attach", ""}, []string{"--attach", "non-empty path"}},
	} {
		t.Run(strings.Join(tc.args, " "), func(t *testing.T) {
			// Every RPC is unimplemented, so a request reaching the fake cannot produce the validation errors below.
			addr := serveCLI(t, &mockDaemon{start: func(*agentdv1.RunSpec) { t.Error("unexpected StartRun") }})
			out, _, err := execCLI(t, addr, nil, tc.args...)
			if err == nil || (out != "" && !strings.HasPrefix(out, "Usage:")) {
				t.Fatalf("invalid flags produced output %q, error %v", out, err)
			}
			mustContain(t, err.Error(), tc.want...)
		})
	}
}

func TestEffectiveCapabilities(t *testing.T) {
	resp := &agentdv1.GetEffectiveCapabilitiesResponse{
		ActiveBundle: &agentdv1.CapabilityBundle{
			BundleVersion: "bundle-1",
			McpServers:    []*agentdv1.McpServerSpec{{Name: "managed", Locked: true}, {Name: "local"}},
			InstructionLayers: []*agentdv1.InstructionLayer{
				{Id: "default-guidance", Priority: 10, Content: "Instruction content"},
				{Id: "local-guidance", Priority: 25},
			},
			Policy: &agentdv1.PolicyGuardrails{
				AllowedRuntimes: []string{"example"}, DeniedRuntimes: []string{"blocked"},
				AllowedModels:                  []string{"model-a", "model-b"},
				AllowedWorkspaceModes:          []agentdv1.WorkspaceMode{agentdv1.WorkspaceMode_WORKSPACE_MODE_DOCKER},
				RequireIsolatedRemoteWorkspace: true, MaxDurationSeconds: 120,
				MinLocalSyncMode:              agentdv1.LocalSyncMode_LOCAL_SYNC_MODE_OFF,
				MaxLocalSyncMode:              agentdv1.LocalSyncMode_LOCAL_SYNC_MODE_FULL_REDACTED,
				AllowSharedLocalCollaboration: true,
			},
		},
		EffectiveLocalSyncMode: agentdv1.LocalSyncMode_LOCAL_SYNC_MODE_METADATA_USAGE,
		RemoteDispatchMode:     "isolated_only", MaxRemoteConcurrentRuns: 3,
	}
	addr := serveCLI(t, &hybridDaemon{capabilities: resp})
	out, _, err := execCLI(t, addr, nil, "capabilities")
	if err != nil {
		t.Fatal(err)
	}
	var rows []string
	for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
		rows = append(rows, strings.Join(strings.Fields(line), " "))
	}
	wantRows := []string{
		"Active bundle version bundle-1", "Effective local sync mode metadata_usage",
		"Remote dispatch mode isolated_only", "Max remote concurrent runs 3",
		"MCP server managed [locked]", "MCP server local", "Instruction layer default-guidance (priority 10)",
		"Instruction layer local-guidance (priority 25)", "Policy guardrails",
		"Allowed runtimes example", "Denied runtimes blocked", "Allowed models model-a, model-b",
		"Allowed workspace modes docker", "Require isolated remote workspace true", "Max duration (seconds) 120",
		"Min local sync mode off", "Max local sync mode full_redacted", "Allow shared local collaboration true",
	}
	if !slices.Equal(rows, wantRows) {
		t.Fatalf("capabilities table:\n%s", out)
	}
	out, _, err = execCLI(t, addr, nil, "capabilities", "--json")
	if err != nil {
		t.Fatal(err)
	}
	assertHybridJSON(t, out, &agentdv1.GetEffectiveCapabilitiesResponse{}, resp)
}

func TestEffectiveCapabilitiesWithoutBundle(t *testing.T) {
	addr := serveCLI(t, &hybridDaemon{
		capabilities: &agentdv1.GetEffectiveCapabilitiesResponse{
			EffectiveLocalSyncMode: agentdv1.LocalSyncMode_LOCAL_SYNC_MODE_OFF, RemoteDispatchMode: "disabled",
		},
	})
	out, _, err := execCLI(t, addr, nil, "capabilities")
	if err != nil {
		t.Fatal(err)
	}
	mustContain(t, out, "Active bundle version", "(none)", "off", "disabled", "MCP servers", "Instruction layers", "Policy guardrails")
}

func TestDaemonEvents(t *testing.T) {
	at := timestamppb.New(time.Date(2026, 12, 8, 4, 0, 0, 0, time.UTC))
	events := []*agentdv1.DaemonEvent{
		{Kind: agentdv1.DaemonEventKind_DAEMON_EVENT_KIND_RUN_STARTED, OccurredAt: at, Run: &agentdv1.RunSummary{
			RunId: "run-1", State: agentdv1.RunState_RUN_STATE_RUNNING, CollaborationMode: agentdv1.CollaborationMode_COLLABORATION_MODE_LOCAL_ONLY,
		}},
		{Kind: agentdv1.DaemonEventKind_DAEMON_EVENT_KIND_COLLABORATION_UPDATED, OccurredAt: at, Run: &agentdv1.RunSummary{
			RunId: "run-1", State: agentdv1.RunState_RUN_STATE_RUNNING, CollaborationMode: agentdv1.CollaborationMode_COLLABORATION_MODE_SHARED,
		}},
		{Kind: agentdv1.DaemonEventKind_DAEMON_EVENT_KIND_RUN_COMPLETED, OccurredAt: at, Run: &agentdv1.RunSummary{
			RunId: "run-1", State: agentdv1.RunState_RUN_STATE_SUCCEEDED, CollaborationMode: agentdv1.CollaborationMode_COLLABORATION_MODE_SHARED,
		}},
		{Kind: agentdv1.DaemonEventKind_DAEMON_EVENT_KIND_CAPABILITY_BUNDLE_UPDATED, OccurredAt: at, CapabilityBundleVersion: "bundle-2"},
		{Kind: agentdv1.DaemonEventKind_DAEMON_EVENT_KIND_CONTROL_PLANE_STATE_CHANGED, OccurredAt: at, ConnectedToControlPlane: true},
		{Kind: agentdv1.DaemonEventKind_DAEMON_EVENT_KIND_CONTROL_PLANE_STATE_CHANGED, OccurredAt: at},
	}
	human := []string{
		"RUN_STARTED 2026-12-08T04:00:00Z run_id=run-1 state=running collaboration=local_only",
		"COLLABORATION_UPDATED 2026-12-08T04:00:00Z run_id=run-1 state=running collaboration=shared",
		"RUN_COMPLETED 2026-12-08T04:00:00Z run_id=run-1 state=succeeded collaboration=shared",
		"CAPABILITY_BUNDLE_UPDATED 2026-12-08T04:00:00Z bundle_version=bundle-2",
		"CONTROL_PLANE_STATE_CHANGED 2026-12-08T04:00:00Z connected_to_control_plane=true",
		"CONTROL_PLANE_STATE_CHANGED 2026-12-08T04:00:00Z connected_to_control_plane=false",
	}
	addr := serveCLI(t, &hybridDaemon{watch: func(_ context.Context, stream *connect.ServerStream[agentdv1.WatchDaemonEventsResponse]) error {
		for _, event := range events {
			if err := stream.Send(&agentdv1.WatchDaemonEventsResponse{Event: event}); err != nil {
				return err
			}
		}
		return nil
	}})
	for _, jsonOut := range []bool{false, true} {
		t.Run(fmt.Sprintf("json=%t", jsonOut), func(t *testing.T) {
			out, _, err := execCLI(t, addr, nil, "events", fmt.Sprintf("--json=%t", jsonOut))
			if err != nil {
				t.Fatal(err)
			}
			lines := strings.Split(strings.TrimSuffix(out, "\n"), "\n")
			if len(lines) != len(events) {
				t.Fatalf("expected %d event lines, got %q", len(events), out)
			}
			if !jsonOut {
				if !slices.Equal(lines, human) {
					t.Fatalf("daemon events:\n%s", out)
				}
				return
			}
			for i, line := range lines {
				assertHybridJSON(t, line, &agentdv1.DaemonEvent{}, events[i])
			}
		})
	}
}

func TestDaemonEventsCancellation(t *testing.T) {
	stopped := make(chan struct{})
	addr := serveCLI(t, &hybridDaemon{watch: func(ctx context.Context, stream *connect.ServerStream[agentdv1.WatchDaemonEventsResponse]) error {
		defer close(stopped)
		if err := stream.Send(&agentdv1.WatchDaemonEventsResponse{Event: &agentdv1.DaemonEvent{
			Kind: agentdv1.DaemonEventKind_DAEMON_EVENT_KIND_RUN_STARTED,
		}}); err != nil {
			return err
		}
		<-ctx.Done()
		return nil
	}})
	timeout, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	ctx, cancel := context.WithCancel(timeout)
	defer cancel()
	out := &cancelingOutput{cancel: cancel}
	cmd := cli.NewRootCmd()
	cmd.SetArgs([]string{"events", "--addr", addr})
	cmd.SetOut(out)
	cmd.SetErr(io.Discard)
	if err := cmd.ExecuteContext(ctx); err != nil {
		t.Fatal(err)
	}
	mustContain(t, out.String(), "RUN_STARTED")
	select {
	case <-stopped:
	case <-timeout.Done():
		t.Fatal("daemon event stream stayed open after cancellation")
	}
}

type cancelingOutput struct {
	bytes.Buffer
	cancel context.CancelFunc
}

func (o *cancelingOutput) Write(p []byte) (int, error) {
	n, err := o.Buffer.Write(p)
	o.cancel()
	return n, err
}

func TestDaemonEventsError(t *testing.T) {
	addr := serveCLI(t, &hybridDaemon{watch: func(_ context.Context, stream *connect.ServerStream[agentdv1.WatchDaemonEventsResponse]) error {
		if err := stream.Send(&agentdv1.WatchDaemonEventsResponse{Event: &agentdv1.DaemonEvent{
			Kind: agentdv1.DaemonEventKind_DAEMON_EVENT_KIND_RUN_STARTED,
		}}); err != nil {
			return err
		}
		return connect.NewError(connect.CodeUnavailable, errors.New("watch interrupted"))
	}})
	out, _, err := execCLI(t, addr, nil, "events")
	if connect.CodeOf(err) != connect.CodeUnavailable {
		t.Fatalf("watch error: %v", err)
	}
	mustContain(t, err.Error(), "watch interrupted")
	mustContain(t, out, "RUN_STARTED")
}

func TestRunForwardsHybridModes(t *testing.T) {
	addr := serveCLI(t, &mockDaemon{start: func(spec *agentdv1.RunSpec) {
		if spec.GetCollaborationMode() != agentdv1.CollaborationMode_COLLABORATION_MODE_SHARED ||
			spec.GetLocalSyncMode() != agentdv1.LocalSyncMode_LOCAL_SYNC_MODE_FULL_REDACTED {
			t.Errorf("RunSpec missing requested hybrid modes: %v", spec)
		}
	}})
	out, _, err := execCLI(t, addr, nil, "run", "hello", "--runtime", "example", "--watch=false",
		"--collaboration", "shared", "--sync-mode", "full_redacted")
	if err != nil {
		t.Fatal(err)
	}
	mustContain(t, out, "run_id=run-1")
}

func TestRunWorkspaceAndAttachments(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join("notes", "first, draft.md")
	for _, tc := range []struct {
		name      string
		args      []string
		prompt    string
		workspace *agentdv1.WorkspaceSpec
		parts     []*agentdv1.InputPart
	}{
		{
			name: "docker with prompt and repeatable attachments",
			args: []string{"review", "--docker-image", "alpine:3", "--docker-network", "bridge",
				"--docker-workdir", "/code", "--workdir", dir, "--attach", file, "--attach", "image.png"},
			prompt: "review",
			workspace: &agentdv1.WorkspaceSpec{
				Mode: agentdv1.WorkspaceMode_WORKSPACE_MODE_DOCKER, ContainerImage: "alpine:3",
				NetworkMode: "bridge", ContainerWorkdir: "/code", LocalPath: dir,
			},
			parts: []*agentdv1.InputPart{
				{Kind: "file_ref", Path: file, Label: "first, draft.md"},
				{Kind: "file_ref", Path: "image.png", Label: "image.png"},
			},
		},
		{
			name: "external workspace with repeatable options",
			args: []string{"review", "--workspace-plugin", "sandbox", "--workdir", dir,
				"--workspace-opt", "value=a,b=c", "--workspace-opt", "empty="},
			prompt: "review",
			workspace: &agentdv1.WorkspaceSpec{
				Mode: agentdv1.WorkspaceMode_WORKSPACE_MODE_PLUGIN, PluginDriver: "sandbox", LocalPath: dir,
				PluginOptions: map[string]string{"value": "a,b=c", "empty": ""},
			},
		},

		{
			name: "worktree with only an attachment",
			args: []string{"--repo-url", "file:///repo", "--base-ref", "main", "--branch", "isolated", "--attach", file},
			workspace: &agentdv1.WorkspaceSpec{
				Mode: agentdv1.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE, RepoUrl: "file:///repo",
				BaseRef: "main", CheckoutBranch: "isolated",
			},
			parts: []*agentdv1.InputPart{{Kind: "file_ref", Path: file, Label: "first, draft.md"}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			received := make(chan *agentdv1.RunSpec, 1)
			addr := serveCLI(t, &mockDaemon{start: func(spec *agentdv1.RunSpec) { received <- spec }})
			out, _, err := execCLI(t, addr, nil, append([]string{"run", "--runtime", "example", "--watch=false"}, tc.args...)...)
			if err != nil {
				t.Fatal(err)
			}
			mustContain(t, out, "run_id=run-1")
			select {
			case spec := <-received:
				assertUUIDv7(t, spec.GetInputId())
				if spec.GetPrompt() != tc.prompt || !proto.Equal(spec.GetWorkspace(), tc.workspace) ||
					!slices.EqualFunc(spec.GetInputParts(), tc.parts, func(a, b *agentdv1.InputPart) bool { return proto.Equal(a, b) }) {
					t.Fatalf("unexpected run spec: %v", spec)
				}
			default:
				t.Fatal("no StartRun RPC received")
			}
		})
	}
}

func TestRunWatchesAttachmentOnlyInitialTurn(t *testing.T) {
	input := make(chan string, 1)
	addr := serveCLI(t, &mockDaemon{
		start: func(spec *agentdv1.RunSpec) { input <- spec.GetInputId() },
		subscribe: func(ctx context.Context, _ *agentdv1.SubscribeEventsRequest, stream *connect.ServerStream[agentdv1.SubscribeEventsResponse]) error {
			if err := sendRecords(stream, controlRecord(1, &agentdv1.ControlEvent{
				Kind: agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, InputId: <-input,
			})); err != nil {
				return err
			}
			// The CLI should cancel its subscription on the attachment's turn boundary.
			<-ctx.Done()
			return nil
		},
	})
	out, _, err := execCLI(t, addr, nil, "run", "--runtime", "example", "--attach", "notes.md")
	if err != nil {
		t.Fatal(err)
	}
	mustContain(t, out, "[turn ended]")
}

func assertHybridJSON(t *testing.T, out string, got, want proto.Message) {
	t.Helper()
	if err := protojson.Unmarshal([]byte(out), got); err != nil {
		t.Fatalf("invalid protojson %q: %v", out, err)
	}
	if !proto.Equal(got, want) {
		t.Fatalf("JSON response = %v, want %v", got, want)
	}
}
