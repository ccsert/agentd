package cli_test

import (
	"context"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type sessionsDaemon struct {
	mockDaemon
	fork func(*agentdv1.ForkRunRequest) *agentdv1.ForkRunResponse
	list func(*agentdv1.ListRuntimeSessionsRequest) *agentdv1.ListRuntimeSessionsResponse
}

func (s *sessionsDaemon) ForkRun(_ context.Context, req *connect.Request[agentdv1.ForkRunRequest]) (*connect.Response[agentdv1.ForkRunResponse], error) {
	return connect.NewResponse(s.fork(req.Msg)), nil
}

func (s *sessionsDaemon) ListRuntimeSessions(_ context.Context, req *connect.Request[agentdv1.ListRuntimeSessionsRequest]) (*connect.Response[agentdv1.ListRuntimeSessionsResponse], error) {
	return connect.NewResponse(s.list(req.Msg)), nil
}

func TestForkWithoutFollow(t *testing.T) {
	workdir, err := filepath.Abs("example-workdir")
	if err != nil {
		t.Fatal(err)
	}
	attachment := filepath.Join("docs", "notes, draft.md")
	for _, tc := range []struct {
		name string
		args []string
		spec *agentdv1.RunSpec
		json bool
	}{
		{name: "defaults to no override or follow"},
		{
			name: "prompt and override flags with follow disabled",
			args: []string{"Try", "again", "--model", "model-2", "--effort", "high", "--system", "Use concise replies",
				"--workdir", "example-workdir", "--collaboration", "shared", "--sync-mode", "full_redacted",
				"--attach", attachment, "--attach", "context.txt", "--follow=false"},
			spec: &agentdv1.RunSpec{
				Prompt: "Try again", Model: "model-2", ReasoningEffort: "high", SystemInstructions: "Use concise replies",
				Workspace:         &agentdv1.WorkspaceSpec{Mode: agentdv1.WorkspaceMode_WORKSPACE_MODE_LOCAL_DIR, LocalPath: workdir},
				CollaborationMode: agentdv1.CollaborationMode_COLLABORATION_MODE_SHARED,
				LocalSyncMode:     agentdv1.LocalSyncMode_LOCAL_SYNC_MODE_FULL_REDACTED,
				InputParts: []*agentdv1.InputPart{
					{Kind: "file_ref", Path: attachment, Label: "notes, draft.md"},
					{Kind: "file_ref", Path: "context.txt", Label: "context.txt"},
				},
			},
		},
		{
			name: "attachment and no-follow with JSON",
			args: []string{"--attach", "notes.md", "--no-follow", "--json"},
			spec: &agentdv1.RunSpec{InputParts: []*agentdv1.InputPart{
				{Kind: "file_ref", Path: "notes.md", Label: "notes.md"},
			}},
			json: true,
		},
		{
			name: "model override without a turn",
			args: []string{"--model", "model-3"},
			spec: &agentdv1.RunSpec{Model: "model-3"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			forked := &agentdv1.ForkRunResponse{
				RunId: "fork-run", SessionId: "fork-session", StreamId: "fork-stream",
				SourceNativeSessionHandle: "source-native", State: agentdv1.RunState_RUN_STATE_RUNNING,
			}
			addr := serveCLI(t, &sessionsDaemon{
				mockDaemon: mockDaemon{subscribe: func(context.Context, *agentdv1.SubscribeEventsRequest, *connect.ServerStream[agentdv1.SubscribeEventsResponse]) error {
					return fmt.Errorf("unexpected subscription")
				}},
				fork: func(req *agentdv1.ForkRunRequest) *agentdv1.ForkRunResponse {
					expected := &agentdv1.ForkRunRequest{SourceRunId: "source-run", OverrideSpec: proto.CloneOf(tc.spec)}
					if tc.spec.GetPrompt() != "" || len(tc.spec.GetInputParts()) != 0 {
						inputID := req.GetOverrideSpec().GetInputId()
						assertUUIDv7(t, inputID)
						expected.OverrideSpec.InputId = inputID
					}
					if !proto.Equal(req, expected) {
						t.Errorf("fork request = %v, want %v", req, expected)
					}
					return forked
				},
			})
			out, stderr, err := execCLI(t, addr, nil, append([]string{"fork", "source-run"}, tc.args...)...)
			if err != nil || stderr != "" {
				t.Fatalf("fork error = %v, stderr = %q", err, stderr)
			}
			if tc.json {
				assertHybridJSON(t, out, &agentdv1.ForkRunResponse{}, forked)
			} else if out != "Forked run fork-run (session fork-session) from source-native\n" {
				t.Fatalf("unexpected fork summary %q", out)
			}
		})
	}
}

func TestForkFollowsEvents(t *testing.T) {
	for _, tc := range []struct {
		name  string
		args  []string
		input bool
		json  bool
	}{
		{name: "prompt follows by default", args: []string{"Try again"}, input: true},
		{name: "attachment follows by default", args: []string{"--attach", "notes.md", "--json"}, input: true, json: true},
		{name: "explicit follow without input", args: []string{"--follow"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			forked := &agentdv1.ForkRunResponse{
				RunId: "fork-run", SessionId: "fork-session", StreamId: "fork-stream", SourceNativeSessionHandle: "source-native",
			}
			inputIDs := make(chan string, 1)
			text := textRecord(1, "response from the fork")
			addr := serveCLI(t, &sessionsDaemon{
				fork: func(req *agentdv1.ForkRunRequest) *agentdv1.ForkRunResponse {
					inputID := req.GetOverrideSpec().GetInputId()
					if tc.input {
						assertUUIDv7(t, inputID)
					} else if req.GetOverrideSpec() != nil {
						t.Errorf("explicit --follow sent override: %v", req)
					}
					inputIDs <- inputID
					return forked
				},
				mockDaemon: mockDaemon{
					subscribe: func(ctx context.Context, req *agentdv1.SubscribeEventsRequest, stream *connect.ServerStream[agentdv1.SubscribeEventsResponse]) error {
						want := &agentdv1.SubscribeEventsRequest{RunId: "fork-run", StreamId: "fork-stream", Follow: true}
						if !proto.Equal(req, want) {
							t.Errorf("subscription = %v, want %v", req, want)
						}
						kind := agentdv1.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL
						if tc.input {
							kind = agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED
						}
						if err := sendRecords(stream, text, controlRecord(2, &agentdv1.ControlEvent{
							Kind: kind, InputId: <-inputIDs,
						})); err != nil {
							return err
						}
						// Keep the stream open so the CLI must stop at the matching boundary.
						<-ctx.Done()
						return nil
					},
				},
			})
			out, stderr, err := execCLI(t, addr, nil, append([]string{"fork", "source-run"}, tc.args...)...)
			if err != nil {
				t.Fatal(err)
			}
			if tc.json {
				lines := strings.Split(strings.TrimSpace(out), "\n")
				if len(lines) != 3 || stderr != "" {
					t.Fatalf("unexpected JSON stream %q, stderr %q", out, stderr)
				}
				assertHybridJSON(t, lines[0], &agentdv1.ForkRunResponse{}, forked)
				assertHybridJSON(t, lines[1], &agentdv1.RecordEnvelope{}, text)
				mustContain(t, lines[2], "CONTROL_EVENT_KIND_TURN_ENDED")
			} else {
				mustContain(t, stderr, "Forked run fork-run (session fork-session) from source-native")
				mustContain(t, out, "response from the fork")
			}
		})
	}
}

func TestSessionsPages(t *testing.T) {
	workdir := t.TempDir()
	page := &agentdv1.ListRuntimeSessionsResponse{
		Sessions: []*agentdv1.RuntimeSessionInfo{
			{RuntimeId: "example", NativeSessionHandle: "native-one", Title: "First\tline\nSecond",
				Workdir: workdir, UpdatedAt: timestamppb.New(time.Date(2026, 12, 8, 6, 5, 4, 0, time.UTC))},
			{RuntimeId: "example", NativeSessionHandle: "native-two", Title: "No timestamp", Workdir: workdir},
		},
		NextCursor: "opaque+next==",
	}
	addr := serveCLI(t, &sessionsDaemon{list: func(req *agentdv1.ListRuntimeSessionsRequest) *agentdv1.ListRuntimeSessionsResponse {
		want := &agentdv1.ListRuntimeSessionsRequest{RuntimeId: "example", Workdir: workdir, Limit: 20}
		if req.GetCursor() != "" {
			want.Cursor = page.GetNextCursor()
			want.Limit = 5
		}
		if !proto.Equal(req, want) {
			t.Errorf("session list request = %v, want %v", req, want)
		}
		if req.GetCursor() != "" {
			return &agentdv1.ListRuntimeSessionsResponse{Sessions: page.Sessions[1:]}
		}
		return page
	}})
	args := []string{"sessions", "--runtime", "example", "--workdir", workdir}
	out, _, err := execCLI(t, addr, nil, args...)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(out), "\n")
	if len(lines) != 4 || !slices.Equal(strings.Fields(lines[0]), strings.Fields("RUNTIME NATIVE_HANDLE TITLE WORKDIR UPDATED_AT")) {
		t.Fatalf("invalid table %q", out)
	}
	mustContain(t, lines[1], "example", "native-one", "First line Second", workdir, "2026-12-08T06:05:04Z")
	mustContain(t, lines[2], "example", "native-two", "No timestamp", workdir)
	if lines[3] != "Next cursor: "+page.GetNextCursor() {
		t.Fatalf("cursor line = %q", lines[3])
	}

	out, _, err = execCLI(t, addr, nil, append(slices.Clone(args), "--json")...)
	if err != nil {
		t.Fatal(err)
	}
	assertHybridJSON(t, out, &agentdv1.ListRuntimeSessionsResponse{}, page)

	out, _, err = execCLI(t, addr, nil, append(args, "--limit", "5", "--cursor", page.GetNextCursor())...)
	if err != nil {
		t.Fatal(err)
	}
	mustContain(t, out, "native-two")
	if strings.Contains(out, "Next cursor:") || strings.Contains(out, "native-one") {
		t.Fatalf("unexpected last page %q", out)
	}
}

func TestSessionCommandValidation(t *testing.T) {
	addr := serveCLI(t, &mockDaemon{})
	for _, tc := range []struct {
		args    []string
		message string
	}{
		{[]string{"sessions"}, `required flag(s) "runtime" not set`},
		{[]string{"sessions", "--runtime", " "}, "--runtime requires a runtime ID"},
		{[]string{"sessions", "--runtime", "example", "--limit", "0"}, "--limit must be greater than zero"},
		{[]string{"fork", " "}, "source_run_id must be non-empty"},
		{[]string{"fork", "source", "--attach", " "}, "--attach requires a non-empty path"},
		{[]string{"fork", "source", "--collaboration", "invalid"}, "invalid --collaboration"},
		{[]string{"fork", "source", "--sync-mode", "invalid"}, "invalid --sync-mode"},
	} {
		t.Run(strings.Join(tc.args, " "), func(t *testing.T) {
			out, _, err := execCLI(t, addr, nil, tc.args...)
			if err == nil || (out != "" && !strings.HasPrefix(out, "Usage:")) {
				t.Fatalf("output = %q, error = %v", out, err)
			}
			mustContain(t, err.Error(), tc.message)
		})
	}
}
