package acp

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	acpsdk "github.com/coder/acp-go-sdk"
)

func TestQwenBuiltinPreset(t *testing.T) {
	for _, spec := range BuiltinPresets() {
		if spec.ID != "qwen" {
			continue
		}
		if spec.DisplayName != "Qwen Code (ACP)" || spec.Executable != "qwen" ||
			!slices.Equal(spec.Args, []string{"--acp"}) || !slices.Equal(spec.VersionArgs, []string{"--version"}) ||
			spec.Source != "builtin" || spec.SupportsSteer || spec.Attribution != pb.AttributionTier_ATTRIBUTION_TIER_OPAQUE {
			t.Fatalf("unexpected Qwen preset: %+v", spec)
		}
		return
	}
	t.Fatal("missing Qwen preset")
}

func TestACPForkSession(t *testing.T) {
	d := fakeDriver(t, "sessions", false)
	workdir := t.TempDir()
	t.Setenv("AGENTD_TEST_ACP_SESSION_CWD", workdir)
	s, err := d.OpenSession(t.Context(), spi.OpenRequest{
		ResolvedWorkdir: workdir,
		Spec:            &pb.RunSpec{ForkSession: true, NativeSessionHandle: "source"},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close(context.Background(), true) })
	if got := s.NativeSessionHandle(); got != "forked" {
		t.Fatalf("native session handle = %q, want forked", got)
	}
	assertSessionCapabilities(t, s.EffectiveCapabilities(), true)
}

func TestACPProbeSessionCapabilities(t *testing.T) {
	for _, scenario := range []string{"sessions", "unsupported-sessions"} {
		t.Run(scenario, func(t *testing.T) {
			d := fakeDriver(t, scenario, false)
			d.spec.VersionArgs = []string{"-test.run=^$"}
			t.Setenv("GORACE", "atexit_sleep_ms=0")
			desc, err := d.Probe(t.Context(), pb.ProbeLevel_PROBE_LEVEL_MODELS)
			if err != nil || desc.GetAuthState() != pb.RuntimeAuthState_RUNTIME_AUTH_STATE_UNKNOWN {
				t.Fatalf("probe did not initialize the agent: %v, %v", desc, err)
			}
			assertSessionCapabilities(t, desc.GetCapabilities(), scenario == "sessions")
		})
	}
}

func assertSessionCapabilities(t *testing.T, caps *pb.RuntimeCapabilities, want bool) {
	t.Helper()
	if caps.GetSupportsFork() != want || caps.GetSupportsSessionList() != want || caps.GetSupportsImageInput() != want {
		t.Fatalf("unexpected session capabilities: %v", caps)
	}
}

func TestACPUnsupportedSessionMethods(t *testing.T) {
	for _, scenario := range []string{"unsupported-sessions", "session-methods-not-found"} {
		t.Run(scenario, func(t *testing.T) {
			d := fakeDriver(t, scenario, false)
			workdir := t.TempDir()
			t.Setenv("AGENTD_TEST_ACP_SESSION_CWD", workdir)
			want := "The ACP handshake did not advertise"
			if scenario == "session-methods-not-found" {
				want = "returned -32601"
			}
			s, err := d.OpenSession(t.Context(), spi.OpenRequest{
				ResolvedWorkdir: workdir,
				Spec:            &pb.RunSpec{ForkSession: true, NativeSessionHandle: "source", Prompt: "must not run"},
			})
			if s != nil || err == nil || !strings.Contains(err.Error(), want) || !strings.Contains(err.Error(), "session/fork") {
				t.Fatalf("session %v, error %v", s, err)
			}
			items, cursor, err := d.ListSessions(t.Context(), workdir, 1, "")
			if len(items) != 0 || cursor != "" || err == nil || !strings.Contains(err.Error(), want) || !strings.Contains(err.Error(), "session/list") {
				t.Fatalf("items %v, cursor %q, error %v", items, cursor, err)
			}
		})
	}
	d := New(Spec{Executable: "missing-acp-fixture"})
	s, err := d.OpenSession(t.Context(), spi.OpenRequest{Spec: &pb.RunSpec{ForkSession: true}})
	if s != nil || err == nil || !strings.Contains(err.Error(), "native_session_handle is required") {
		t.Fatalf("session %v, error %v", s, err)
	}
}

func TestACPListSessionsPagination(t *testing.T) {
	d := fakeDriver(t, "sessions", false)
	workdir := t.TempDir()
	t.Setenv("AGENTD_TEST_ACP_SESSION_CWD", workdir)
	var cursor string
	for i, want := range []string{"first", "second", "third"} {
		items, next, err := d.ListSessions(t.Context(), workdir, 1, cursor)
		if err != nil || len(items) != 1 || items[0].GetNativeSessionHandle() != want {
			t.Fatalf("page %d, items %v, cursor %q, error %v", i, items, next, err)
		}
		if item := items[0]; item.GetRuntimeId() != d.ID() || item.GetTitle() != want+" title" ||
			item.GetWorkdir() != workdir || !item.GetUpdatedAt().AsTime().Equal(time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC)) {
			t.Fatalf("unexpected session metadata: %v", item)
		}
		if i == 1 && next != "next-page" || i == 2 && next != "" || i == 0 && (next == "" || next == "next-page") {
			t.Fatalf("unexpected cursor after page %d: %q", i, next)
		}
		cursor = next
	}
}

func (a *fakeAgent) UnstableForkSession(_ context.Context, req acpsdk.UnstableForkSessionRequest) (acpsdk.UnstableForkSessionResponse, error) {
	var resp acpsdk.UnstableForkSessionResponse
	if req.SessionId != "source" || req.Cwd != os.Getenv("AGENTD_TEST_ACP_SESSION_CWD") {
		return resp, errors.New("invalid fork request")
	}
	switch a.scenario {
	case "sessions":
		resp.SessionId = "forked"
		return resp, nil
	case "session-methods-not-found":
		return resp, acpsdk.NewMethodNotFound("session/fork")
	default:
		return resp, errors.New("fork called without capability")
	}
}

func (a *fakeAgent) ListSessions(_ context.Context, req acpsdk.ListSessionsRequest) (acpsdk.ListSessionsResponse, error) {
	var resp acpsdk.ListSessionsResponse
	if req.Cwd == nil || *req.Cwd != os.Getenv("AGENTD_TEST_ACP_SESSION_CWD") {
		return resp, errors.New("invalid list workdir")
	}
	switch a.scenario {
	case "sessions", "cross-directory-sessions":
	case "session-methods-not-found", "gemini-list-method-missing":
		return resp, acpsdk.NewMethodNotFound("session/list")
	default:
		return resp, errors.New("list called without capability")
	}
	if a.scenario == "cross-directory-sessions" {
		next := "agentd-acp:literal-native-cursor"
		switch {
		case req.Cursor == nil:
			return acpsdk.ListSessionsResponse{
				Sessions: []acpsdk.SessionInfo{
					{SessionId: "leak-before", Cwd: filepath.Dir(*req.Cwd)},
					{SessionId: "one", Cwd: *req.Cwd + string(os.PathSeparator) + "."},
					{SessionId: "leak-middle", Cwd: "relative"},
					{SessionId: "two", Cwd: *req.Cwd},
				}, NextCursor: &next,
			}, nil
		case *req.Cursor == next:
			third := "next-final"
			return acpsdk.ListSessionsResponse{
				Sessions: []acpsdk.SessionInfo{{SessionId: "leak-only", Cwd: filepath.Dir(*req.Cwd)}}, NextCursor: &third,
			}, nil
		case *req.Cursor == "next-final":
			return acpsdk.ListSessionsResponse{Sessions: []acpsdk.SessionInfo{{SessionId: "three", Cwd: *req.Cwd}}}, nil
		default:
			return resp, errors.New("unexpected opaque upstream cursor")
		}
	}
	var ids []string
	switch {
	case req.Cursor == nil:
		next := "next-page"
		ids, resp.NextCursor = []string{"first", "second"}, &next
	case *req.Cursor == "next-page":
		ids = []string{"third"}
	default:
		return resp, errors.New("invalid native list cursor")
	}
	updated := "2026-12-08T00:00:00Z"
	for _, id := range ids {
		title := id + " title"
		resp.Sessions = append(resp.Sessions, acpsdk.SessionInfo{
			SessionId: acpsdk.SessionId(id), Cwd: *req.Cwd, Title: &title, UpdatedAt: &updated,
		})
	}
	return resp, nil
}

func TestACPListSessionsFiltersDirectoriesAcrossNativePages(t *testing.T) {
	d := fakeDriver(t, "cross-directory-sessions", false)
	workdir := t.TempDir()
	t.Setenv("AGENTD_TEST_ACP_SESSION_CWD", workdir)
	var cursor string
	for _, want := range []string{"one", "two", "", "three"} {
		items, next, err := d.ListSessions(t.Context(), workdir, 1, cursor)
		if err != nil {
			t.Fatal(err)
		}
		if want == "" {
			if len(items) != 0 {
				t.Fatalf("cross-directory session escaped filtering: %v", items)
			}
		} else if len(items) != 1 || items[0].GetNativeSessionHandle() != want {
			t.Fatalf("items = %v, want %q", items, want)
		}
		if (next == "") != (want == "three") {
			t.Fatalf("unexpected cursor %q after %q", next, want)
		}
		cursor = next
	}
}

func TestCodeBuddyBuiltinPreset(t *testing.T) {
	for _, spec := range BuiltinPresets() {
		if spec.ID == "codebuddy" {
			if spec.Executable != "codebuddy" || !slices.Equal(spec.Args, []string{"--acp"}) {
				t.Fatalf("unexpected CodeBuddy preset: %+v", spec)
			}
			return
		}
	}
	t.Fatal("missing CodeBuddy preset")
}
