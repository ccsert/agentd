package codex

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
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
	if err != nil || cursor != sessionViews[1].cursorPrefix || len(second) != 1 ||
		second[0].GetNativeSessionHandle() != "second" || second[0].GetTitle() != "Named thread" {
		t.Fatalf("second page %v, cursor %q, error %v", second, cursor, err)
	}
	last, cursor, err := d.ListSessions(t.Context(), workdir, 1, cursor)
	if err != nil || cursor != "" || len(last) != 0 {
		t.Fatalf("last page %v, cursor %q, error %v", last, cursor, err)
	}
}

func (s *fakeServer) fork(msg rpcMessage) {
	var params threadParams
	if json.Unmarshal(msg.Params, &params) != nil || params.ThreadID != "source" ||
		params.Model != "fork-model" || params.Cwd != os.Getenv("AGENTD_CODEX_TEST_CWD") {
		s.t.Fatalf("unexpected thread/fork params: %s", msg.Params)
	}
	if want := os.Getenv("AGENTD_TEST_CODEX_REVIEWER"); want != "" && params.ApprovalsReviewer != want {
		s.t.Fatalf("expected reviewer %q, got %q", want, params.ApprovalsReviewer)
	}
	if s.scenario == "fork-anchor" || s.scenario == "fork-ignored" {
		var request struct {
			LastTurnID string `json:"lastTurnId"`
		}
		if json.Unmarshal(msg.Params, &request) != nil || request.LastTurnID != "first" {
			s.t.Fatalf("expected fork anchor: %s", msg.Params)
		}
	} else if strings.Contains(string(msg.Params), "lastTurnId") {
		s.t.Fatal("unexpected fork anchor")
	}
	if s.scenario == "fork-not-found" {
		s.send(rpcMessage{ID: msg.ID, Error: &rpcError{Code: -32601, Message: "Method not found"}})
		return
	}
	s.reply(msg.ID, map[string]any{"thread": map[string]string{"id": "forked"}, "approvalsReviewer": params.ApprovalsReviewer})
}

func (s *fakeServer) listThreads(msg rpcMessage) {
	var params struct {
		Limit       int
		Cwd         string
		Cursor      *string
		SourceKinds []string
	}
	if json.Unmarshal(msg.Params, &params) != nil || params.Limit != 1 || params.Cwd != os.Getenv("AGENTD_CODEX_TEST_CWD") {
		s.t.Fatalf("unexpected thread/list params: %s", msg.Params)
	}
	if slices.Contains(params.SourceKinds, "appServer") {
		s.reply(msg.ID, map[string]any{"data": []any{}})
		return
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

func TestCodexDualHomePaginationAndReopen(t *testing.T) {
	native, store, workdir := t.TempDir(), t.TempDir(), t.TempDir()
	t.Setenv("CODEX_HOME", native)
	t.Setenv("AGENTD_TEST_CODEX_HOME", filepath.Join(store, "codex"))
	d := fakeDriver(t, "dual-home")
	d.sessionStoreDir = store
	req := spi.OpenRequest{ResolvedWorkdir: workdir, Spec: &pb.RunSpec{ApprovalMode: "ask"}}
	open := func(want string) {
		t.Helper()
		s, err := d.OpenSession(t.Context(), req)
		if err != nil {
			t.Fatal(err)
		}
		defer closeSession(t, s)
		if s.NativeSessionHandle() != want {
			t.Fatalf("handle=%q want=%q", s.NativeSessionHandle(), want)
		}
	}
	open("same-id")
	req.Spec.ModelProvider = &pb.ModelProviderConfig{BaseUrl: "http://127.0.0.1:1", ProviderId: "fixture"}
	open(managedHandlePrefix + "same-id")

	cursor := ""
	var handles []string
	for i := 0; i < 8; i++ {
		// A new Driver has only persisted home state and the returned cursor.
		reopened := NewWithSessionStore(d.executable, store)
		reopened.prefixArgs = d.prefixArgs
		d = reopened
		items, next, err := d.ListSessions(t.Context(), workdir, 1, cursor)
		if err != nil || len(items) > 1 {
			t.Fatalf("page %d: items=%v cursor=%q error=%v", i, items, next, err)
		}
		for _, item := range items {
			handles = append(handles, item.GetNativeSessionHandle())
		}
		cursor = next
		if cursor == "" {
			break
		}
	}
	want := []string{"same-id", managedHandlePrefix + "same-id", managedHandlePrefix + "next-id"}
	if cursor != "" || !slices.Equal(handles, want) {
		t.Fatalf("pagination returned %v cursor %q, want %v", handles, cursor, want)
	}
	req.Spec.ModelProvider = nil
	for _, handle := range []string{"same-id", managedHandlePrefix + "same-id"} {
		req.Spec.NativeSessionHandle = handle
		req.Spec.ForkSession = false
		open(handle)
		req.Spec.ForkSession = true
		prefix := ""
		if strings.HasPrefix(handle, managedHandlePrefix) {
			prefix = managedHandlePrefix
		}
		open(prefix + "forked")
	}
}

func (s *fakeServer) dualHomeSession(msg rpcMessage) {
	home := os.Getenv("CODEX_HOME")
	managed := home == os.Getenv("AGENTD_TEST_CODEX_HOME")
	marker := filepath.Join(home, "session-source")
	source := "native"
	if managed {
		source = "managed"
	}
	if msg.Method == "thread/start" {
		if err := os.WriteFile(marker, []byte(source), 0o600); err != nil {
			s.t.Fatal(err)
		}
	}
	data, err := os.ReadFile(marker)
	if err != nil || string(data) != source {
		s.t.Fatalf("wrong persisted source in %s: %q %v", home, data, err)
	}
	if msg.Method == "thread/list" {
		var params struct {
			Limit       int
			Cursor      string
			SourceKinds []string
		}
		if json.Unmarshal(msg.Params, &params) != nil || params.Limit != 1 {
			s.t.Fatalf("unexpected paging params: %s", msg.Params)
		}
		if slices.Contains(params.SourceKinds, "appServer") != managed {
			s.reply(msg.ID, map[string]any{"data": []any{}})
			return
		}
		id, next := "same-id", ""
		if managed {
			if params.Cursor == "" {
				next = "inside-managed"
			} else if params.Cursor == "inside-managed" {
				id = "next-id"
			} else {
				s.t.Fatalf("unexpected managed cursor %q", params.Cursor)
			}
		}
		s.reply(msg.ID, map[string]any{"data": []map[string]string{{"id": id}}, "nextCursor": next})
		return
	}
	var params threadParams
	if json.Unmarshal(msg.Params, &params) != nil || params.ApprovalsReviewer != "user" {
		s.t.Fatalf("unexpected open params: %s", msg.Params)
	}
	id := "same-id"
	if msg.Method != "thread/start" && params.ThreadID != id {
		s.t.Fatalf("scope prefix was forwarded to Codex: %s", msg.Params)
	}
	if msg.Method == "thread/fork" {
		id = "forked"
	}
	s.reply(msg.ID, map[string]any{"thread": map[string]string{"id": id}, "approvalsReviewer": params.ApprovalsReviewer})
}

func TestCodexForkAnchorChecksTail(t *testing.T) {
	for _, scenario := range []string{"fork-anchor", "fork-ignored"} {
		t.Run(scenario, func(t *testing.T) {
			d := fakeDriver(t, scenario)
			workdir := t.TempDir()
			t.Setenv("AGENTD_CODEX_TEST_CWD", workdir)
			s, err := d.OpenSession(t.Context(), spi.OpenRequest{ResolvedWorkdir: workdir, Spec: &pb.RunSpec{ForkSession: true, NativeSessionHandle: "source", Model: "fork-model", ForkAnchor: "first"}})
			if s != nil {
				defer closeSession(t, s)
			}
			if scenario == "fork-ignored" {
				if s != nil || err == nil || !strings.Contains(err.Error(), "did not confirm") {
					t.Fatalf("ignored anchor %v: %v", s, err)
				}
			} else if err != nil || s == nil || !s.EffectiveCapabilities().GetSupportsForkAnchor() {
				t.Fatalf("anchored session %v: %v", s, err)
			}
		})
	}
}
