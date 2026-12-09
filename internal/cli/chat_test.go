package cli

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
)

type chatUTF8Daemon struct {
	agentdv1connect.UnimplementedDaemonServiceHandler
	delivered      []string
	cancelCalls    int
	completeIfIdle bool
}

func (d *chatUTF8Daemon) StartRun(_ context.Context, _ *connect.Request[agentdv1.StartRunRequest]) (*connect.Response[agentdv1.StartRunResponse], error) {
	return connect.NewResponse(&agentdv1.StartRunResponse{
		RunId:     "run-utf8-1",
		SessionId: "sess-utf8-1",
		StreamId:  "stream-utf8-1",
	}), nil
}

func (d *chatUTF8Daemon) SubscribeEvents(ctx context.Context, _ *connect.Request[agentdv1.SubscribeEventsRequest], _ *connect.ServerStream[agentdv1.SubscribeEventsResponse]) error {
	<-ctx.Done()
	return nil
}

func (d *chatUTF8Daemon) DeliverInput(_ context.Context, req *connect.Request[agentdv1.DeliverInputRequest]) (*connect.Response[agentdv1.DeliverInputResponse], error) {
	d.delivered = append(d.delivered, req.Msg.GetInput().GetContent())
	return connect.NewResponse(&agentdv1.DeliverInputResponse{
		Result: &agentdv1.CommandResult{
			Accepted:       true,
			DeliveryStatus: agentdv1.DeliveryStatus_DELIVERY_STATUS_STARTED,
		},
	}), nil
}

func (d *chatUTF8Daemon) CancelRun(_ context.Context, req *connect.Request[agentdv1.CancelRunRequest]) (*connect.Response[agentdv1.CancelRunResponse], error) {
	d.cancelCalls++
	d.completeIfIdle = req.Msg.GetCompleteIfIdle()
	return connect.NewResponse(&agentdv1.CancelRunResponse{
		Result: &agentdv1.CommandResult{
			RunId:    req.Msg.GetRunId(),
			Accepted: true,
		},
	}), nil
}

func TestChatSanitizesInvalidUTF8Input(t *testing.T) {
	daemon := &chatUTF8Daemon{}
	mux := http.NewServeMux()
	path, handler := agentdv1connect.NewDaemonServiceHandler(daemon)
	mux.Handle(path, handler)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	// Simulate orphaned UTF-8 bytes left by canonical tty backspace on a 3-byte
	// full-width CJK punctuation character ("？" = EF BC 9F -> backspaced 1 byte -> EF BC).
	input := "能帮我看看当前这个项目是做什么的吗\xef\xbc?\n\xff\xfe\n/quit\n"
	var stdout, stderr bytes.Buffer
	cmd := NewRootCmd()
	cmd.SetArgs([]string{"chat", "--addr", srv.URL, "--runtime", "codex"})
	cmd.SetIn(strings.NewReader(input))
	cmd.SetOut(&stdout)
	cmd.SetErr(&stderr)
	if err := cmd.ExecuteContext(t.Context()); err != nil {
		t.Fatalf("chat failed: %v\nstderr: %s", err, stderr.String())
	}

	if len(daemon.delivered) != 1 || daemon.delivered[0] != "能帮我看看当前这个项目是做什么的吗?" {
		t.Fatalf("delivered = %q; want [\"能帮我看看当前这个项目是做什么的吗?\"]", daemon.delivered)
	}
	if !strings.Contains(stderr.String(), "stripped invalid UTF-8 bytes") {
		t.Fatalf("expected invalid UTF-8 warning in stderr, got: %s", stderr.String())
	}
	if daemon.cancelCalls != 1 || !daemon.completeIfIdle {
		t.Fatalf("expected chat exit to close run with complete_if_idle=true, got calls=%d completeIfIdle=%t", daemon.cancelCalls, daemon.completeIfIdle)
	}
}

func TestChatDetachAndKeepAliveSkipClose(t *testing.T) {
	for _, tc := range []struct {
		name  string
		args  []string
		input string
	}{
		{name: "detach-command", args: []string{"chat", "--runtime", "codex"}, input: "/detach\n"},
		{name: "keep-alive-flag", args: []string{"chat", "--runtime", "codex", "--keep-alive"}, input: "/quit\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			daemon := &chatUTF8Daemon{}
			mux := http.NewServeMux()
			path, handler := agentdv1connect.NewDaemonServiceHandler(daemon)
			mux.Handle(path, handler)
			srv := httptest.NewServer(mux)
			defer srv.Close()

			var stdout, stderr bytes.Buffer
			cmd := NewRootCmd()
			cmd.SetArgs(append(tc.args, "--addr", srv.URL))
			cmd.SetIn(strings.NewReader(tc.input))
			cmd.SetOut(&stdout)
			cmd.SetErr(&stderr)
			if err := cmd.ExecuteContext(t.Context()); err != nil {
				t.Fatalf("chat failed: %v\nstderr: %s", err, stderr.String())
			}
			if daemon.cancelCalls != 0 {
				t.Fatalf("expected %s to leave run active, got %d CancelRun calls", tc.name, daemon.cancelCalls)
			}
		})
	}
}

func TestEnableChatTTYUTF8NonTTYNoOp(t *testing.T) {
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	defer w.Close()

	restore := enableChatTTYUTF8(r)
	restore()
	restoreStr := enableChatTTYUTF8(strings.NewReader("hi"))
	restoreStr()
}
