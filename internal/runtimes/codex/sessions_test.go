package codex

import (
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestCodexForkSession(t *testing.T) {
	d := fakeDriver(t, "fork")
	workdir := t.TempDir()
	t.Setenv("AGENTD_CODEX_TEST_CWD", workdir)
	s, err := d.OpenSession(t.Context(), spi.OpenRequest{
		ResolvedWorkdir: workdir,
		Spec:            &pb.RunSpec{ForkSession: true, NativeSessionHandle: "source", Model: "fork-model"},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { closeSession(t, s) })
	if got := s.NativeSessionHandle(); got != "forked" {
		t.Fatalf("native session handle = %q, want forked", got)
	}
	reader := eventReader{t: t, ch: s.Events()}
	opened := reader.control(pb.ControlEventKind_CONTROL_EVENT_KIND_SESSION_OPENED, "")
	caps := opened.GetControlEvent().GetCapabilities()
	if opened.GetNativeSessionId() != "forked" || !caps.GetSupportsFork() ||
		!caps.GetSupportsSessionList() || !caps.GetSupportsImageInput() {
		t.Fatalf("unexpected fork session event: %v", opened)
	}
}

func TestCodexForkRefusals(t *testing.T) {
	t.Run("missing handle", func(t *testing.T) {
		d := New("missing-codex-fixture")
		s, err := d.OpenSession(t.Context(), spi.OpenRequest{Spec: &pb.RunSpec{ForkSession: true}})
		if s != nil || err == nil || !strings.Contains(err.Error(), "native_session_handle is required") {
			t.Fatalf("session %v, error %v", s, err)
		}
	})
	t.Run("method not found", func(t *testing.T) {
		d := fakeDriver(t, "fork-not-found")
		workdir := t.TempDir()
		t.Setenv("AGENTD_CODEX_TEST_CWD", workdir)
		s, err := d.OpenSession(t.Context(), spi.OpenRequest{
			ResolvedWorkdir: workdir,
			Spec:            &pb.RunSpec{ForkSession: true, NativeSessionHandle: "source", Model: "fork-model"},
		})
		if s != nil || err == nil || !strings.Contains(err.Error(), "Codex server does not support thread/fork") {
			t.Fatalf("session %v, error %v", s, err)
		}
	})
}

func TestCodexListSessions(t *testing.T) {
	d := fakeDriver(t, "list")
	workdir := t.TempDir()
	t.Setenv("AGENTD_CODEX_TEST_CWD", workdir)
	first, cursor, err := d.ListSessions(t.Context(), workdir, 1, "")
	if err != nil || cursor != "next-page" || len(first) != 1 {
		t.Fatalf("first page %v, cursor %q, error %v", first, cursor, err)
	}
	if s := first[0]; s.GetRuntimeId() != "codex" || s.GetNativeSessionHandle() != "first" ||
		s.GetTitle() != "First preview" || s.GetWorkdir() != workdir ||
		!s.GetUpdatedAt().AsTime().Equal(time.Unix(1750000000, 0)) {
		t.Fatalf("unexpected first session %v", s)
	}
	second, cursor, err := d.ListSessions(t.Context(), workdir, 1, cursor)
	if err != nil || cursor != "" || len(second) != 1 ||
		second[0].GetNativeSessionHandle() != "second" || second[0].GetTitle() != "Named thread" {
		t.Fatalf("second page %v, cursor %q, error %v", second, cursor, err)
	}
}

func (s *fakeServer) fork(msg rpcMessage) {
	var params threadParams
	if json.Unmarshal(msg.Params, &params) != nil || params.ThreadID != "source" ||
		params.Model != "fork-model" || params.Cwd != os.Getenv("AGENTD_CODEX_TEST_CWD") {
		s.t.Fatalf("unexpected thread/fork params: %s", msg.Params)
	}
	if s.scenario == "fork-not-found" {
		s.send(rpcMessage{ID: msg.ID, Error: &rpcError{Code: -32601, Message: "Method not found"}})
		return
	}
	s.reply(msg.ID, map[string]any{"thread": map[string]string{"id": "forked"}})
}

func (s *fakeServer) listThreads(msg rpcMessage) {
	var params struct {
		Limit  int
		Cwd    string
		Cursor *string
	}
	if json.Unmarshal(msg.Params, &params) != nil || params.Limit != 1 || params.Cwd != os.Getenv("AGENTD_CODEX_TEST_CWD") {
		s.t.Fatalf("unexpected thread/list params: %s", msg.Params)
	}
	if params.Cursor == nil {
		s.reply(msg.ID, map[string]any{
			"data":       []map[string]any{{"id": "first", "preview": "First preview", "cwd": params.Cwd, "updatedAt": 1750000000}},
			"nextCursor": "next-page",
		})
		return
	}
	if *params.Cursor != "next-page" {
		s.t.Fatalf("unexpected thread/list cursor: %q", *params.Cursor)
	}
	s.reply(msg.ID, map[string]any{
		"data":       []map[string]any{{"id": "second", "name": "Named thread", "preview": "Other text", "cwd": params.Cwd}},
		"nextCursor": nil,
	})
}
