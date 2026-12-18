package local_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/local"
	"connectrpc.com/connect"
	"github.com/coder/acp-go-sdk"
)

// Exercise the real socket, grant store, kernel, ACP transport and WAL. The
// test process supplies an offline agent, without any external model account.
type echoPeer struct {
	acp.Agent
	conn  *acp.AgentSideConnection
	ready chan struct{}
}

func runFixture() {
	if slices.Contains(os.Args, "--version") {
		fmt.Println("sdk-echo 1.0")
		return
	}
	agent := &echoPeer{ready: make(chan struct{})}
	agent.conn = acp.NewAgentSideConnection(agent, os.Stdout, os.Stdin)
	close(agent.ready)
	<-agent.conn.Done()
}

func (*echoPeer) Initialize(context.Context, acp.InitializeRequest) (acp.InitializeResponse, error) {
	out := acp.InitializeResponse{ProtocolVersion: acp.ProtocolVersionNumber}
	out.AgentCapabilities.LoadSession = true
	return out, nil
}
func (*echoPeer) NewSession(context.Context, acp.NewSessionRequest) (acp.NewSessionResponse, error) {
	return acp.NewSessionResponse{SessionId: "echo-session"}, nil
}
func (*echoPeer) LoadSession(_ context.Context, r acp.LoadSessionRequest) (acp.LoadSessionResponse, error) {
	if r.SessionId != "echo-session" {
		return acp.LoadSessionResponse{}, errors.New("wrong session")
	}
	return acp.LoadSessionResponse{}, nil
}
func (*echoPeer) Cancel(context.Context, acp.CancelNotification) error { return nil }
func (a *echoPeer) Prompt(ctx context.Context, r acp.PromptRequest) (acp.PromptResponse, error) {
	<-a.ready
	text := r.Prompt[0].Text.Text
	if text == "approve" {
		reply, err := a.conn.RequestPermission(ctx, acp.RequestPermissionRequest{
			SessionId: r.SessionId,
			ToolCall:  acp.ToolCallUpdate{ToolCallId: "test-read", Title: acp.PatchSet("Read fixture?"), Kind: acp.PatchSet(acp.ToolKindRead)},
			Options:   []acp.PermissionOption{{OptionId: "allow", Name: "Allow", Kind: acp.PermissionOptionKindAllowOnce}, {OptionId: "deny", Name: "Deny", Kind: acp.PermissionOptionKindRejectOnce}},
		})
		if err != nil {
			return acp.PromptResponse{}, err
		}
		if reply.Outcome.Selected == nil {
			return acp.PromptResponse{}, errors.New("missing decision")
		}
		text = string(reply.Outcome.Selected.OptionId)
	}
	err := a.conn.SessionUpdate(ctx, acp.SessionNotification{SessionId: r.SessionId, Update: acp.UpdateAgentMessageText("reply:" + text)})
	return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, err
}

func echoHost(t *testing.T) *local.Host {
	t.Helper()
	opts := isolatedOptions(t)
	dir := filepath.Join(os.Getenv("HOME"), ".agentd", "runtimes.d")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	manifest := fmt.Sprintf(`apiVersion: agentd.dev/v1
kind: RuntimeManifest
metadata:
  id: sdk-echo
  displayName: SDK Echo
spec:
  protocolFamily: acp
  executable: %q
  args: ["--local-sdk-fixture"]
  versionArgs: ["--local-sdk-fixture", "--version"]
  capabilities:
    supportsResume: true
`, exe)
	if err := os.WriteFile(filepath.Join(dir, "echo.yaml"), []byte(manifest), 0600); err != nil {
		t.Fatal(err)
	}
	host, err := local.EnsureLocal(t.Context(), opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if err := host.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	return host
}

func readTurn(t *testing.T, ctx context.Context, s *local.Session, want string, finish bool) {
	t.Helper()
	var reply string
	var terminal, answered bool
	for e, err := range s.Events(ctx) {
		if err != nil {
			t.Fatal(err)
		}
		reply += e.Text
		if e.Interaction != nil {
			activity, err := s.Activity(ctx)
			if err != nil || activity.GetPhase() != pb.SessionPhase_SESSION_PHASE_WAITING_APPROVAL {
				t.Fatalf("approval state %v %v", activity, err)
			}
			saved := s.Cursor()
			pending, err := s.PendingInteractions(ctx)
			if err != nil || len(pending) != 1 || pending[0].RequestId != e.Interaction.RequestId || pending[0].Prompt == "" || saved != s.Cursor() {
				t.Fatalf("pending interaction recovery %v %v", pending, err)
			}
			if err := s.Answer(ctx, &pb.AnswerInteractionCommand{RequestId: e.Interaction.RequestId, Approved: true}); err != nil {
				t.Fatal(err)
			}
			answered = true
		}
		if e.TurnEnded && !finish {
			break
		}
		if e.Terminal {
			terminal = true
			if ctl := e.Record.GetControlEvent(); ctl.RunState != pb.RunState_RUN_STATE_SUCCEEDED {
				t.Fatalf("terminal %v", ctl)
			}
		}
	}
	if reply != want || terminal != finish || answered != (want == "reply:allow") {
		t.Fatalf("reply=%q terminal=%v approval=%v", reply, terminal, answered)
	}
}

func TestDesktopSession(t *testing.T) {
	host := echoHost(t)
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	defer cancel()
	opts := local.SessionOptions{Runtime: "sdk-echo", Directory: t.TempDir(), ApprovalMode: "ask"}
	s, err := host.NewSession(ctx, opts)
	if err != nil {
		t.Fatal(err)
	}
	initial := &pb.DeliverInputCommand{InputId: "first-id", Content: "first"}
	if err := s.SendInput(ctx, initial); err != nil {
		t.Fatal(err)
	}
	if err := s.SendInput(ctx, initial); err != nil {
		t.Fatal(err)
	}
	readTurn(t, ctx, s, "reply:first", false)
	cursor := s.Cursor()
	if cursor.AfterSeq == 0 {
		t.Fatal("missing checkpoint")
	}
	status, err := s.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !status.GetActivity().GetCanSend() || status.Activity.GetIsGenerating() || status.Activity.GetCanInterrupt() || status.Activity.GetPhase() != pb.SessionPhase_SESSION_PHASE_IDLE || status.State != pb.RunState_RUN_STATE_RUNNING {
		t.Fatalf("idle conversation %v", status)
	}
	list, err := host.Client.ListRuns(ctx, connect.NewRequest(&pb.ListRunsRequest{SessionId: status.SessionId}))
	if err != nil || len(list.Msg.Runs) != 1 || list.Msg.Runs[0].GetActivity().GetPhase() != status.Activity.Phase {
		t.Fatalf("list inconsistent with detail: %v %v", list, err)
	}
	path, _ := filepath.EvalSymlinks(opts.Directory)
	if status.ResolvedWorkdir != path {
		t.Fatalf("got workdir %q, want %q", status.ResolvedWorkdir, path)
	}
	if err := s.Send(ctx, "approve"); err != nil {
		t.Fatal(err)
	}
	restored, err := host.Resume(ctx, cursor)
	if err != nil {
		t.Fatal(err)
	}
	readTurn(t, ctx, restored, "reply:allow", false)
	if err := restored.Finish(ctx); err != nil {
		t.Fatal(err)
	}
	readTurn(t, ctx, restored, "", true)
	if err := restored.Send(ctx, "ignored"); !errors.Is(err, local.ErrEnded) {
		t.Fatal(err)
	}
	opts.ContinueRunID = cursor.RunID
	opts.SingleTurn = true
	next, err := host.NewSession(ctx, opts)
	if err != nil {
		t.Fatal(err)
	}
	if err := next.Send(ctx, "third"); err != nil {
		t.Fatal(err)
	}
	readTurn(t, ctx, next, "reply:third", true)
	nextStatus, err := next.Status(ctx)
	if err != nil || nextStatus.SessionId != status.SessionId || nextStatus.StreamId == cursor.StreamID {
		t.Fatalf("bad continuation %v %v", nextStatus, err)
	}
	t.Log("project, two turns, approval, reattachment, native continuation OK")
}

func TestScratchSession(t *testing.T) {
	host := echoHost(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	s, err := host.NewSession(ctx, local.SessionOptions{Runtime: "sdk-echo", SingleTurn: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Send(ctx, "one"); err != nil {
		t.Fatal(err)
	}
	readTurn(t, ctx, s, "reply:one", true)
	status, err := s.Status(ctx)
	if err != nil || status.WorkspaceSummary.GetMode() != pb.WorkspaceMode_WORKSPACE_MODE_EPHEMERAL {
		t.Fatalf("scratch %v %v", status, err)
	}
	if _, err := os.Stat(status.ResolvedWorkdir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("scratch cleanup %v", err)
	}
}
