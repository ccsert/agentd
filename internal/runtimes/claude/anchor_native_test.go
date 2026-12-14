package claude

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestNativeClaudeForkAnchor(t *testing.T) {
	exe := os.Getenv("AGENTD_TEST_NATIVE_CLAUDE")
	if exe == "" {
		t.Skip("set AGENTD_TEST_NATIVE_CLAUDE to the local CLI")
	}
	home, cwd := t.TempDir(), t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	t.Setenv("CLAUDE_CONFIG_DIR", filepath.Join(home, ".claude"))
	t.Setenv("CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC", "1")
	t.Setenv("ANTHROPIC_API_KEY", "loopback-key")
	for _, name := range []string{"ANTHROPIC_AUTH_TOKEN", "CLAUDE_CODE_OAUTH_TOKEN", "ANTHROPIC_CUSTOM_HEADERS", "CLAUDE_CODE_USE_BEDROCK", "CLAUDE_CODE_USE_VERTEX", "CLAUDE_CODE_USE_FOUNDRY"} {
		t.Setenv(name, "")
	}
	var checked, resumed, sent atomic.Bool
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		body := string(raw)
		if strings.Contains(body, "branch-query") {
			if !strings.Contains(body, "first-marker") || strings.Contains(body, "excluded-marker") {
				t.Error("incorrect history in forked model input")
			}
			checked.Store(true)
		}
		if strings.Contains(body, "verify-original") {
			if !strings.Contains(body, "first-marker") || !strings.Contains(body, "excluded-marker") || strings.Contains(body, "branch-query") {
				t.Error("fork altered original history")
			}
			resumed.Store(true)
		}
		r.Body = io.NopCloser(bytes.NewReader(raw))
		nativeClaudeMessages(&sent)(w, r)
	}))
	defer api.Close()
	t.Setenv("ANTHROPIC_BASE_URL", api.URL)
	driver := New(exe)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	turn := func(input, handle, anchor string) (string, string) {
		t.Helper()
		s, err := driver.OpenSession(ctx, spi.OpenRequest{ResolvedWorkdir: cwd, ScratchDir: t.TempDir(), Spec: &pb.RunSpec{Model: "claude-sonnet-4-6", UserConfigurationMode: "exclude", Prompt: input, NativeSessionHandle: handle, ForkSession: anchor != "", ForkAnchor: anchor}})
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close(context.Background(), true)
		for {
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case rec, ok := <-s.Events():
				if !ok {
					t.Fatal("session ended before turn")
				}
				if e := rec.GetControlEvent(); e.GetKind() == pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED {
					if e.GetForkAnchor() == "" || e.GetRunState() != pb.RunState_RUN_STATE_SUCCEEDED {
						t.Fatalf("turn end: %v", e)
					}
					return s.NativeSessionHandle(), e.GetForkAnchor()
				}
			}
		}
	}
	source, anchor := turn("first-marker", "", "")
	if id, next := turn("excluded-marker", source, ""); id != source || anchor == next {
		t.Fatal("did not resume the source")
	}
	if id, _ := turn("branch-query", source, anchor); id == "" || id == source || !checked.Load() {
		t.Fatal("missing forked model request")
	}
	if id, _ := turn("verify-original", source, ""); id != source || !resumed.Load() {
		t.Fatal("could not resume original after fork")
	}
}
