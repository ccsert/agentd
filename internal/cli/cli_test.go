package cli_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agentd.dev/agentd/internal/cli"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
	"github.com/google/uuid"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

type mockDaemon struct {
	agentdv1connect.UnimplementedDaemonServiceHandler
	status    *agentdv1.GetStatusResponse
	start     func(*agentdv1.RunSpec)
	subscribe func(context.Context, *agentdv1.SubscribeEventsRequest, *connect.ServerStream[agentdv1.SubscribeEventsResponse]) error
	deliver   func(*agentdv1.DeliverInputRequest) *agentdv1.CommandResult
	abort     func(*agentdv1.AbortRunRequest)
	withdraw  func(*agentdv1.WithdrawInputRequest)
	answer    func(*agentdv1.AnswerInteractionRequest)
	cancel    func(*agentdv1.CancelRunRequest) *agentdv1.CommandResult
}

func (s *mockDaemon) GetStatus(context.Context, *connect.Request[agentdv1.GetStatusRequest]) (*connect.Response[agentdv1.GetStatusResponse], error) {
	return connect.NewResponse(s.status), nil
}

func (s *mockDaemon) StartRun(_ context.Context, req *connect.Request[agentdv1.StartRunRequest]) (*connect.Response[agentdv1.StartRunResponse], error) {
	s.start(req.Msg.GetSpec())
	return connect.NewResponse(&agentdv1.StartRunResponse{
		RunId: "run-1", SessionId: "session-1", StreamId: "stream-1", State: agentdv1.RunState_RUN_STATE_RUNNING,
	}), nil
}

func (s *mockDaemon) SubscribeEvents(ctx context.Context, req *connect.Request[agentdv1.SubscribeEventsRequest], stream *connect.ServerStream[agentdv1.SubscribeEventsResponse]) error {
	return s.subscribe(ctx, req.Msg, stream)
}

func (s *mockDaemon) DeliverInput(_ context.Context, req *connect.Request[agentdv1.DeliverInputRequest]) (*connect.Response[agentdv1.DeliverInputResponse], error) {
	result := s.deliver(req.Msg)
	result.CommandId, result.RunId = req.Msg.GetCommandId(), req.Msg.GetRunId()
	return connect.NewResponse(&agentdv1.DeliverInputResponse{Result: result}), nil
}

func (s *mockDaemon) AbortRun(_ context.Context, req *connect.Request[agentdv1.AbortRunRequest]) (*connect.Response[agentdv1.AbortRunResponse], error) {
	s.abort(req.Msg)
	result := &agentdv1.CommandResult{CommandId: req.Msg.GetCommandId(), RunId: req.Msg.GetRunId(), Accepted: true}
	return connect.NewResponse(&agentdv1.AbortRunResponse{Result: result}), nil
}

func (s *mockDaemon) CancelRun(ctx context.Context, req *connect.Request[agentdv1.CancelRunRequest]) (*connect.Response[agentdv1.CancelRunResponse], error) {
	if s.cancel == nil {
		return s.UnimplementedDaemonServiceHandler.CancelRun(ctx, req)
	}
	return connect.NewResponse(&agentdv1.CancelRunResponse{Result: s.cancel(req.Msg)}), nil
}

func (s *mockDaemon) WithdrawInput(_ context.Context, req *connect.Request[agentdv1.WithdrawInputRequest]) (*connect.Response[agentdv1.WithdrawInputResponse], error) {
	s.withdraw(req.Msg)
	result := &agentdv1.CommandResult{CommandId: req.Msg.GetCommandId(), RunId: req.Msg.GetRunId(), Accepted: true}
	return connect.NewResponse(&agentdv1.WithdrawInputResponse{Result: result}), nil
}

func (s *mockDaemon) AnswerInteraction(_ context.Context, req *connect.Request[agentdv1.AnswerInteractionRequest]) (*connect.Response[agentdv1.AnswerInteractionResponse], error) {
	s.answer(req.Msg)
	result := &agentdv1.CommandResult{CommandId: req.Msg.GetCommandId(), RunId: req.Msg.GetRunId(), Accepted: true}
	return connect.NewResponse(&agentdv1.AnswerInteractionResponse{Result: result}), nil
}

func serveCLI(t *testing.T, handler agentdv1connect.DaemonServiceHandler) string {
	t.Helper()
	mux := http.NewServeMux()
	path, rpc := agentdv1connect.NewDaemonServiceHandler(handler)
	mux.Handle(path, rpc)
	server := httptest.NewServer(h2c.NewHandler(mux, &http2.Server{}))
	t.Cleanup(server.Close)
	return server.URL
}

func execCLI(t *testing.T, addr string, in io.Reader, args ...string) (string, string, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var out, diagnostics bytes.Buffer
	execute := cli.NewRootCmd()
	if addr != "" {
		args = append([]string{"--addr", addr}, args...)
	}
	execute.SetArgs(args)
	execute.SetIn(in)
	execute.SetOut(&out)
	execute.SetErr(&diagnostics)
	err := execute.ExecuteContext(ctx)
	return out.String(), diagnostics.String(), err
}

func mustContain(t *testing.T, s string, fragments ...string) {
	t.Helper()
	for _, fragment := range fragments {
		if !strings.Contains(s, fragment) {
			t.Errorf("output %q is missing %q", s, fragment)
		}
	}
}

func assertUUIDv7(t *testing.T, value string) {
	t.Helper()
	id, err := uuid.Parse(value)
	if err != nil || id.Version() != 7 {
		t.Errorf("expected UUIDv7, got %q", value)
	}
}

func TestStatus(t *testing.T) {
	addr := serveCLI(t, &mockDaemon{status: &agentdv1.GetStatusResponse{
		Machine: &agentdv1.MachineDescriptor{MachineId: "machine-1", ProfileName: "work", AgentdVersion: "v0.2.0",
			Runtimes: []*agentdv1.RuntimeDescriptor{
				{RuntimeId: "example", Installed: true, Version: "1.2.3"}, {RuntimeId: "missing"},
			}},
		ActiveRunCount: 2, ConnectedToControlPlane: true,
	}})
	cfg := filepath.Join(t.TempDir(), "test.yaml")
	if err := os.WriteFile(cfg, []byte("listen_addr: "+addr+"\nlocal_auth: false\n"), 0600); err != nil {
		t.Fatal(err)
	}
	out, _, err := execCLI(t, "", nil, "--profile", "work", "--config", cfg, "status")
	if err != nil {
		t.Fatal(err)
	}
	mustContain(t, out, "machine-1", "work", "v0.2.0", "connected", "Active runs", "2", "example 1.2.3")
	if strings.Contains(out, "missing") {
		t.Fatalf("uninstalled runtime printed in human status: %s", out)
	}
	out, _, err = execCLI(t, strings.TrimPrefix(addr, "http://"), nil, "status", "--json")
	if err != nil {
		t.Fatal(err)
	}
	var status agentdv1.GetStatusResponse
	if err := protojson.Unmarshal([]byte(out), &status); err != nil || status.GetActiveRunCount() != 2 {
		t.Fatalf("status JSON %q: %v", out, err)
	}
}

func TestCLIDoesNotForwardBearerOnRedirect(t *testing.T) {
	var reached atomic.Bool
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		reached.Store(true)
		w.WriteHeader(http.StatusUnauthorized)
	}))
	t.Cleanup(target.Close)
	redirect := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer explicit-token" {
			t.Error("original request is missing authorization")
		}
		http.Redirect(w, r, target.URL+r.URL.Path, http.StatusTemporaryRedirect)
	}))
	t.Cleanup(redirect.Close)

	if _, _, err := execCLI(t, redirect.URL, nil, "--token", "explicit-token", "status"); err == nil {
		t.Fatal("status unexpectedly succeeded after a redirect")
	}
	if reached.Load() {
		t.Fatal("authenticated request was forwarded to a different endpoint")
	}
}

func TestRunDetached(t *testing.T) {
	specs := make(chan *agentdv1.RunSpec, 2)
	addr := serveCLI(t, &mockDaemon{
		start: func(spec *agentdv1.RunSpec) { specs <- spec },
		subscribe: func(context.Context, *agentdv1.SubscribeEventsRequest, *connect.ServerStream[agentdv1.SubscribeEventsResponse]) error {
			t.Error("detached run subscribed to events")
			return nil
		},
	})
	out, stderr, err := execCLI(t, addr, nil, "run", "--runtime", "example", "--watch=false", "--model", "model",
		"--effort", "high", "--system", "directions", "--resume", "native", "--run-id", "my-run",
		"--session-id", "my-session", "--input-id", "my-input", "--workdir", ".", "--actor", "operator",
		"--user-questions", "host", "hello", "world")
	if err != nil || stderr != "" {
		t.Fatalf("run: %v, stderr %q", err, stderr)
	}
	mustContain(t, out, "run_id=run-1", "session_id=session-1", "stream_id=stream-1")
	dir, err := filepath.Abs(".")
	if err != nil {
		t.Fatal(err)
	}
	want := &agentdv1.RunSpec{
		RunId: "my-run", SessionId: "my-session", InputId: "my-input", RuntimeId: "example", Model: "model",
		ReasoningEffort: "high", SystemInstructions: "directions", Prompt: "hello world", NativeSessionHandle: "native",
		UserQuestionsMode: "host", Sender: &agentdv1.ActorRef{ActorId: "operator", DisplayName: "operator", Kind: "cli"},
		Workspace: &agentdv1.WorkspaceSpec{Mode: agentdv1.WorkspaceMode_WORKSPACE_MODE_LOCAL_DIR, LocalPath: dir},
	}
	if got := <-specs; !proto.Equal(got, want) {
		t.Fatalf("spec = %v, want %v", got, want)
	}
	out, _, err = execCLI(t, addr, nil, "run", "--json", "--runtime", "example", "--watch=false",
		"--resume", "native", "--repo-url", "file:///repo", "--base-ref", "main", "--branch", "new", "--workdir", ".")
	if err != nil {
		t.Fatal(err)
	}
	spec := <-specs
	wantWorkspace := &agentdv1.WorkspaceSpec{Mode: agentdv1.WorkspaceMode_WORKSPACE_MODE_GIT_WORKTREE,
		RepoUrl: "file:///repo", BaseRef: "main", CheckoutBranch: "new"}
	if !proto.Equal(spec.GetWorkspace(), wantWorkspace) || spec.GetPrompt() != "" || spec.GetUserQuestionsMode() != "unattended" {
		t.Fatalf("resume spec: %v", spec)
	}
	var started agentdv1.StartRunResponse
	if err := protojson.Unmarshal([]byte(out), &started); err != nil || started.GetStreamId() != "stream-1" {
		t.Fatalf("start JSON %q: %v", out, err)
	}
}

func TestRunStreamsInitialTurn(t *testing.T) {
	ended := agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED
	failure := &agentdv1.FailureDetail{Code: agentdv1.FailureCode_FAILURE_CODE_TIMEOUT, Message: "initial turn timed out"}
	for _, tc := range []struct {
		name    string
		json    bool
		kind    agentdv1.ControlEventKind
		failure *agentdv1.FailureDetail
	}{
		{name: "human", kind: ended},
		{name: "ndjson", json: true, kind: ended},
		{name: "turn failure", json: true, kind: ended, failure: failure},
		{name: "run failure", kind: agentdv1.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL, failure: failure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inputIDs := make(chan string, 1)
			addr := serveCLI(t, &mockDaemon{
				start: func(spec *agentdv1.RunSpec) {
					assertUUIDv7(t, spec.GetInputId())
					inputIDs <- spec.GetInputId()
				},
				subscribe: func(ctx context.Context, req *agentdv1.SubscribeEventsRequest, stream *connect.ServerStream[agentdv1.SubscribeEventsResponse]) error {
					if req.GetRunId() != "run-1" || !req.GetFollow() {
						t.Errorf("subscribe: %v", req)
					}
					child := controlRecord(3, &agentdv1.ControlEvent{Kind: ended, Failure: failure})
					child.AgentPath = []string{"child"}
					other := controlRecord(4, &agentdv1.ControlEvent{Kind: ended, InputId: "later-input"})
					last := controlRecord(5, &agentdv1.ControlEvent{Kind: tc.kind, InputId: <-inputIDs, Failure: tc.failure})
					if err := sendRecords(stream, textRecord(1, "hel"), textRecord(2, "lo"), child, other, last, textRecord(6, "too late")); err != nil {
						return err
					}
					<-ctx.Done()
					return nil
				},
			})
			out, stderr, err := execCLI(t, addr, nil, "run", "--runtime", "example", "--prompt", "test",
				fmt.Sprintf("--json=%t", tc.json))
			if tc.failure == nil && err != nil {
				t.Fatal(err)
			}
			if tc.failure != nil {
				if err == nil {
					t.Fatal("failed run returned zero")
				}
				mustContain(t, err.Error(), "FAILURE_CODE_TIMEOUT", tc.failure.GetMessage())
			}
			mustContain(t, stderr, "run_id=run-1")
			if tc.json {
				records := decodeRecords(t, out)
				if len(records) != 5 || records[4].GetControlEvent().GetKind() != tc.kind {
					t.Fatalf("unexpected records: %v", records)
				}
			} else {
				mustContain(t, out, "hello\n", "[turn ended]")
			}
			if strings.Contains(out, "too late") {
				t.Fatalf("wrote records after initial result: %q", out)
			}
		})
	}
}

func TestRunClosesAfterInitialTurn(t *testing.T) {
	failure := &agentdv1.FailureDetail{Code: agentdv1.FailureCode_FAILURE_CODE_BUDGET_EXCEEDED, Message: "test budget exhausted"}
	for _, tc := range []struct {
		name    string
		failure *agentdv1.FailureDetail
		status  agentdv1.DeliveryStatus
	}{
		{"success", nil, agentdv1.DeliveryStatus_DELIVERY_STATUS_STARTED},
		{"failure", failure, agentdv1.DeliveryStatus_DELIVERY_STATUS_STARTED},
		{"failure after auto close", failure, agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_NO_ACTIVE_TURN},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cancelled := make(chan *agentdv1.CancelRunRequest, 1)
			addr := serveCLI(t, &mockDaemon{
				start: func(*agentdv1.RunSpec) {},
				subscribe: func(_ context.Context, _ *agentdv1.SubscribeEventsRequest, stream *connect.ServerStream[agentdv1.SubscribeEventsResponse]) error {
					return sendRecords(stream, controlRecord(1, &agentdv1.ControlEvent{
						Kind: agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, Failure: tc.failure,
					}))
				},
				cancel: func(req *agentdv1.CancelRunRequest) *agentdv1.CommandResult {
					cancelled <- req
					return &agentdv1.CommandResult{Accepted: tc.status == agentdv1.DeliveryStatus_DELIVERY_STATUS_STARTED, DeliveryStatus: tc.status}
				},
			})
			_, _, err := execCLI(t, addr, nil, "run", "--runtime", "example", "--prompt", "test", "--close-after-turn")
			select {
			case request := <-cancelled:
				if !request.GetCompleteIfIdle() || request.GetForceKill() || request.GetRunId() != "run-1" {
					t.Fatalf("unexpected close request: %v", request)
				}
			default:
				t.Fatal("run did not request session close")
			}
			if tc.failure == nil && err != nil {
				t.Fatal(err)
			}
			if tc.failure != nil && (err == nil || !strings.Contains(err.Error(), failure.GetMessage())) {
				t.Fatalf("initial turn failure was lost: %v", err)
			}
		})
	}
}

func TestWatchReplayAndFollow(t *testing.T) {
	for _, follow := range []bool{false, true} {
		t.Run(fmt.Sprintf("follow=%t", follow), func(t *testing.T) {
			addr := serveCLI(t, &mockDaemon{subscribe: func(ctx context.Context, req *agentdv1.SubscribeEventsRequest, stream *connect.ServerStream[agentdv1.SubscribeEventsResponse]) error {
				if req.GetStreamId() != "stream-1" || req.GetAfterSeq() != 7 || req.GetFollow() != follow {
					t.Errorf("subscribe: %v", req)
				}
				err := sendRecords(stream,
					semanticRecord(8, &agentdv1.SemanticEvent{Kind: agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_REASONING_DELTA, Text: "planning"}),
					semanticRecord(9, &agentdv1.SemanticEvent{Kind: agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_STARTED, ToolName: "read", ToolCallId: "tool-1"}),
					semanticRecord(10, &agentdv1.SemanticEvent{Kind: agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_COMPLETED, ToolCallId: "tool-1"}),
					controlRecord(11, &agentdv1.ControlEvent{Kind: agentdv1.ControlEventKind_CONTROL_EVENT_KIND_INTERACTION_REQUESTED,
						Interaction: &agentdv1.InteractionRequest{RequestId: "req-1", Kind: "question", Prompt: "Pick", Options: []string{"a", "b"}}}),
					controlRecord(12, &agentdv1.ControlEvent{Kind: agentdv1.ControlEventKind_CONTROL_EVENT_KIND_USAGE_REPORTED, Usage: &agentdv1.UsageMetrics{InputTokens: 21, OutputTokens: 7}}))
				if err != nil || !follow {
					return err
				}
				if err := sendRecords(stream, controlRecord(13, &agentdv1.ControlEvent{Kind: agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED}),
					textRecord(14, "next turn"), controlRecord(15, &agentdv1.ControlEvent{Kind: agentdv1.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL, RunState: agentdv1.RunState_RUN_STATE_SUCCEEDED})); err != nil {
					return err
				}
				<-ctx.Done()
				return nil
			}})
			out, _, err := execCLI(t, addr, nil, "watch", "--stream", "stream-1", "--after-seq", "7", fmt.Sprintf("--follow=%t", follow))
			if err != nil {
				t.Fatal(err)
			}
			mustContain(t, out, "[reasoning] planning", "[tool started] read (tool-1)", "tool completed",
				"request_id=req-1", "options: a, b", "input=21 output=7")
			if follow {
				mustContain(t, out, "next turn", "SUCCEEDED")
			}
		})
	}
}

func semanticRecord(seq uint64, event *agentdv1.SemanticEvent) *agentdv1.RecordEnvelope {
	return &agentdv1.RecordEnvelope{Seq: seq, Payload: &agentdv1.RecordEnvelope_SemanticEvent{SemanticEvent: event}}
}

func textRecord(seq uint64, value string) *agentdv1.RecordEnvelope {
	return semanticRecord(seq, &agentdv1.SemanticEvent{Kind: agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA, Text: value})
}

func controlRecord(seq uint64, event *agentdv1.ControlEvent) *agentdv1.RecordEnvelope {
	return &agentdv1.RecordEnvelope{Seq: seq, Payload: &agentdv1.RecordEnvelope_ControlEvent{ControlEvent: event}}
}

func sendRecords(stream *connect.ServerStream[agentdv1.SubscribeEventsResponse], records ...*agentdv1.RecordEnvelope) error {
	for _, record := range records {
		if err := stream.Send(&agentdv1.SubscribeEventsResponse{Record: record}); err != nil {
			return err
		}
	}
	return nil
}

func decodeRecords(t *testing.T, out string) []*agentdv1.RecordEnvelope {
	t.Helper()
	var records []*agentdv1.RecordEnvelope
	for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
		var record agentdv1.RecordEnvelope
		if err := protojson.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("record JSON %q: %v", line, err)
		}
		records = append(records, &record)
	}
	return records
}

func TestSteerDeliveryModes(t *testing.T) {
	now := agentdv1.DeliveryMode_DELIVERY_MODE_NOW
	for _, tc := range []struct {
		flag     string
		mode     agentdv1.DeliveryMode
		status   agentdv1.DeliveryStatus
		rejected bool
	}{
		{"", now, agentdv1.DeliveryStatus_DELIVERY_STATUS_INJECTED, false},
		{"after_turn", agentdv1.DeliveryMode_DELIVERY_MODE_AFTER_TURN, agentdv1.DeliveryStatus_DELIVERY_STATUS_QUEUED_LOCAL_WAL, false},
		{"when_idle", agentdv1.DeliveryMode_DELIVERY_MODE_WHEN_IDLE, agentdv1.DeliveryStatus_DELIVERY_STATUS_STARTED, false},
		{"interrupt", agentdv1.DeliveryMode_DELIVERY_MODE_INTERRUPT, agentdv1.DeliveryStatus_DELIVERY_STATUS_INTERRUPTED_AND_STARTED, false},
		{"now", now, agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_NO_ACTIVE_TURN, true},
	} {
		t.Run(tc.status.String(), func(t *testing.T) {
			requests := make(chan *agentdv1.DeliverInputRequest, 1)
			addr := serveCLI(t, &mockDaemon{deliver: func(req *agentdv1.DeliverInputRequest) *agentdv1.CommandResult {
				requests <- req
				result := &agentdv1.CommandResult{Accepted: !tc.rejected, DeliveryStatus: tc.status}
				if tc.rejected {
					result.Failure = &agentdv1.FailureDetail{Code: agentdv1.FailureCode_FAILURE_CODE_INTERNAL, Message: "no active turn"}
				}
				return result
			}})
			args := []string{"steer", "run-1", "check", "logs", "--actor", "me"}
			if tc.flag != "" {
				args = []string{"steer", "--run", "run-1", "--message", "check logs", "--actor", "me", "--mode", tc.flag,
					"--command-id", "explicit-command", "--input-id", "explicit-input", "--json"}
			}
			out, _, err := execCLI(t, addr, nil, args...)
			if (err != nil) != tc.rejected {
				t.Fatalf("steer error = %v, rejected=%t", err, tc.rejected)
			}
			req := <-requests
			if req.GetRunId() != "run-1" || req.GetInput().GetContent() != "check logs" ||
				req.GetInput().GetMode() != tc.mode || req.GetSender().GetActorId() != "me" || req.GetSender().GetKind() != "cli" {
				t.Fatalf("deliver: %v", req)
			}
			if tc.flag == "" {
				assertUUIDv7(t, req.GetCommandId())
				assertUUIDv7(t, req.GetInput().GetInputId())
				mustContain(t, out, "status=INJECTED", "command_id="+req.GetCommandId(), "input_id="+req.GetInput().GetInputId())
			} else {
				if req.GetCommandId() != "explicit-command" || req.GetInput().GetInputId() != "explicit-input" {
					t.Fatalf("explicit IDs lost: %v", req)
				}
				var receipt struct {
					InputID string          `json:"input_id"`
					Result  json.RawMessage `json:"result"`
				}
				var result agentdv1.CommandResult
				if json.Unmarshal([]byte(out), &receipt) != nil || protojson.Unmarshal(receipt.Result, &result) != nil ||
					receipt.InputID != req.GetInput().GetInputId() || result.GetCommandId() != req.GetCommandId() ||
					result.GetDeliveryStatus() != tc.status || result.GetAccepted() == tc.rejected {
					t.Fatalf("receipt: %q", out)
				}
			}
			if tc.rejected {
				mustContain(t, err.Error(), "REJECTED_NO_ACTIVE_TURN", "no active turn", "FAILURE_CODE_INTERNAL")
			}
		})
	}
}

func TestAbortWithdrawAnswer(t *testing.T) {
	aborts := make(chan *agentdv1.AbortRunRequest, 1)
	withdrawals := make(chan *agentdv1.WithdrawInputRequest, 1)
	answers := make(chan *agentdv1.AnswerInteractionRequest, 2)
	addr := serveCLI(t, &mockDaemon{
		abort:    func(req *agentdv1.AbortRunRequest) { aborts <- req },
		withdraw: func(req *agentdv1.WithdrawInputRequest) { withdrawals <- req },
		answer:   func(req *agentdv1.AnswerInteractionRequest) { answers <- req },
	})
	for _, args := range [][]string{
		{"abort", "run-1", "--reason", "stop turn", "--command-id", "abort-1"},
		{"withdraw", "run-1", "input-1"},
		{"answer", "run-1", "req-1", "--approve", "--text", "fine", "--option", "one, two", "--option", "three", "--actor", "me", "--command-id", "answer-1"},
		{"answer", "run-1", "req-2", "--deny"},
	} {
		out, _, err := execCLI(t, addr, nil, args...)
		if err != nil {
			t.Fatalf("%s: %v", args[0], err)
		}
		mustContain(t, out, "accepted=true", "command_id=")
	}
	if req := <-aborts; req.GetRunId() != "run-1" || req.GetReason() != "stop turn" || req.GetCommandId() != "abort-1" {
		t.Fatalf("abort: %v", req)
	}
	req := <-withdrawals
	assertUUIDv7(t, req.GetCommandId())
	if req.GetRunId() != "run-1" || req.GetInputId() != "input-1" {
		t.Fatalf("withdraw: %v", req)
	}
	answer := <-answers
	if answer.GetRunId() != "run-1" || answer.GetCommandId() != "answer-1" || answer.GetSender().GetDisplayName() != "me" ||
		answer.GetAnswer().GetRequestId() != "req-1" || !answer.GetAnswer().GetApproved() || answer.GetAnswer().GetAnswerText() != "fine" ||
		!slices.Equal(answer.GetAnswer().GetSelectedOptions(), []string{"one, two", "three"}) {
		t.Fatalf("answer: %v", answer)
	}
	if denial := <-answers; denial.GetAnswer().GetApproved() || denial.GetAnswer().GetRequestId() != "req-2" {
		t.Fatalf("denial: %v", denial)
	}
	if _, _, err := execCLI(t, addr, nil, "answer", "run-1", "req-3", "--approve", "--deny"); err == nil {
		t.Fatal("allowed both approval and denial")
	}
}

func TestChatDispatchAndCancel(t *testing.T) {
	events := make(chan *agentdv1.RecordEnvelope, 8)
	stopped := make(chan struct{})
	calls := make(chan string, 8)
	addr := serveCLI(t, &mockDaemon{
		start: func(spec *agentdv1.RunSpec) {
			if spec.GetPrompt() != "" || spec.GetRuntimeId() != "example" || spec.GetUserQuestionsMode() != "host" {
				t.Errorf("chat start spec: %v", spec)
			}
		},
		subscribe: func(ctx context.Context, req *agentdv1.SubscribeEventsRequest, stream *connect.ServerStream[agentdv1.SubscribeEventsResponse]) error {
			defer close(stopped)
			if req.GetRunId() != "run-1" || !req.GetFollow() {
				t.Errorf("chat subscribe: %v", req)
			}
			for {
				select {
				case rec := <-events:
					if err := sendRecords(stream, rec); err != nil {
						return err
					}
				case <-ctx.Done():
					return nil
				}
			}
		},
		deliver: func(req *agentdv1.DeliverInputRequest) *agentdv1.CommandResult {
			assertUUIDv7(t, req.GetCommandId())
			assertUUIDv7(t, req.GetInput().GetInputId())
			calls <- req.GetInput().GetMode().String() + " " + req.GetInput().GetContent()
			if req.GetSender().GetActorId() != "operator" {
				t.Errorf("chat deliver sender: %v", req.GetSender())
			}
			if req.GetInput().GetMode() == agentdv1.DeliveryMode_DELIVERY_MODE_AFTER_TURN {
				events <- textRecord(1, "reply to "+req.GetInput().GetContent())
				events <- controlRecord(2, &agentdv1.ControlEvent{Kind: agentdv1.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED})
			}
			return &agentdv1.CommandResult{Accepted: true, DeliveryStatus: agentdv1.DeliveryStatus_DELIVERY_STATUS_STARTED}
		},
		abort: func(req *agentdv1.AbortRunRequest) { calls <- "abort " + req.GetReason() },
		answer: func(req *agentdv1.AnswerInteractionRequest) {
			answer := req.GetAnswer()
			calls <- fmt.Sprintf("answer %s %t %s", answer.GetRequestId(), answer.GetApproved(), answer.GetAnswerText())
		},
	})

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	lines := strings.NewReader("first\n/steer do it\n/interrupt replace\nsecond\n/answer q1 approve looks fine\n/abort finish\n")
	reader, writer := io.Pipe()
	defer reader.Close()
	defer writer.Close()
	out := &notifyingOutput{ready: make(chan struct{})}
	var result error
	var diagnostics bytes.Buffer
	var wg sync.WaitGroup
	wg.Go(func() {
		command := cli.NewRootCmd()
		command.SetArgs([]string{"chat", "--addr", addr, "--runtime", "example", "--actor", "operator", "--user-questions", "host"})
		command.SetIn(reader)
		command.SetOut(out)
		command.SetErr(&diagnostics)
		result = command.ExecuteContext(ctx)
	})
	defer func() {
		cancel()
		wg.Wait()
	}()
	if _, err := io.Copy(writer, lines); err != nil {
		t.Fatal(err)
	}
	select {
	case <-out.ready:
	case <-ctx.Done():
		t.Fatal("chat did not stream both turns")
	}
	if _, err := io.WriteString(writer, "/quit\nextra input\n"); err != nil && !errors.Is(err, io.ErrClosedPipe) {
		t.Fatal(err)
	}
	wg.Wait()
	if result != nil {
		t.Fatal(result)
	}
	select {
	case <-stopped:
	case <-ctx.Done():
		t.Fatal("stream not canceled on /quit")
	}
	mustContain(t, diagnostics.String(), "run_id=run-1", "accepted=true")
	mustContain(t, out.String(), "reply to first", "reply to second", "[turn ended]")
	close(calls)
	var actual []string
	for call := range calls {
		actual = append(actual, call)
	}
	want := []string{"DELIVERY_MODE_AFTER_TURN first", "DELIVERY_MODE_NOW do it",
		"DELIVERY_MODE_INTERRUPT replace", "DELIVERY_MODE_AFTER_TURN second", "answer q1 true looks fine", "abort finish"}
	if !slices.Equal(actual, want) {
		t.Fatalf("calls %v, want %v", actual, want)
	}
}

type notifyingOutput struct {
	bytes.Buffer
	ready chan struct{}
	once  sync.Once
}

func (out *notifyingOutput) Write(p []byte) (int, error) {
	n, err := out.Buffer.Write(p)
	if strings.Contains(out.String(), "reply to second\n[turn ended]") {
		out.once.Do(func() { close(out.ready) })
	}
	return n, err
}

func TestChatStopsWhileWaitingForStdin(t *testing.T) {
	for _, stopWithTerminal := range []bool{false, true} {
		t.Run(fmt.Sprintf("terminal=%t", stopWithTerminal), func(t *testing.T) {
			started := make(chan struct{})
			finish := make(chan struct{})
			addr := serveCLI(t, &mockDaemon{
				start: func(*agentdv1.RunSpec) {},
				subscribe: func(ctx context.Context, _ *agentdv1.SubscribeEventsRequest, stream *connect.ServerStream[agentdv1.SubscribeEventsResponse]) error {
					close(started)
					select {
					case <-ctx.Done():
						return nil
					case <-finish:
						return sendRecords(stream, controlRecord(1, &agentdv1.ControlEvent{Kind: agentdv1.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL}))
					}
				},
			})
			reader, writer, err := os.Pipe()
			if err != nil {
				t.Fatal(err)
			}
			defer reader.Close()
			defer writer.Close()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			execute := cli.NewRootCmd()
			execute.SetIn(reader)
			execute.SetOut(io.Discard)
			execute.SetErr(io.Discard)
			execute.SetArgs([]string{"chat", "--runtime", "example", "--addr", addr})
			result := make(chan error, 1)
			go func() { result <- execute.ExecuteContext(ctx) }()
			select {
			case <-started:
			case <-time.After(5 * time.Second):
				t.Fatal("subscription did not start")
			}
			if stopWithTerminal {
				close(finish)
			} else {
				cancel()
			}
			select {
			case err := <-result:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("chat blocked in stdin read")
			}
		})
	}
}
