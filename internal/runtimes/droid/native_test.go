package droid

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestNativeDroid(t *testing.T) {
	exe := os.Getenv("AGENTD_TEST_DROID")
	if exe == "" {
		t.Skip("set AGENTD_TEST_DROID to an official Droid executable")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 42*time.Second)
	requestStarted := make(chan struct{}, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" {
			http.Error(w, "unsupported path", 404)
			return
		}
		var body struct {
			Messages json.RawMessage
			Tools    []json.RawMessage
		}
		if json.NewDecoder(r.Body).Decode(&body) != nil {
			http.Error(w, "invalid body", 400)
			return
		}
		if len(body.Tools) > 0 && strings.Contains(string(body.Messages), "wait-for-interrupt") {
			select {
			case requestStarted <- struct{}{}:
			default:
			}
			select {
			case <-r.Context().Done():
			case <-ctx.Done():
			}
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, `data: {"id":"chatcmpl-1","object":"chat.completion.chunk","model":"fixture","choices":[{"index":0,"delta":{"role":"assistant","content":"fixture-ok"},"finish_reason":null}]}

data: {"id":"chatcmpl-1","object":"chat.completion.chunk","model":"fixture","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}

data: [DONE]

`)
	}))
	defer srv.Close()
	defer cancel()
	home := t.TempDir()
	if err := os.Mkdir(filepath.Join(home, ".factory"), 0700); err != nil {
		t.Fatal(err)
	}
	cfg, _ := json.Marshal(fields{"customModels": []fields{{"model": "fixture", "provider": "generic-chat-completion-api", "baseUrl": srv.URL + "/v1", "displayName": "Fixture", "apiKey": "fixture"}}})
	if err := os.WriteFile(filepath.Join(home, ".factory", "settings.json"), cfg, 0600); err != nil {
		t.Fatal(err)
	}
	d := New(exe)
	d.env = []string{"HOME=" + home, "TMPDIR=" + home, "PATH=/usr/bin:/bin", "USERPROFILE=" + home, "HTTP_PROXY=http://127.0.0.1:1", "HTTPS_PROXY=http://127.0.0.1:1", "NO_PROXY=localhost,127.0.0.1", "SYSTEMROOT=" + os.Getenv("SYSTEMROOT")}
	req := spi.OpenRequest{ResolvedWorkdir: t.TempDir(), Spec: &pb.RunSpec{Model: "custom:Fixture-0", ApprovalMode: "ask", Prompt: "fixture-request"}}
	for i := 0; i < 2; i++ {
		s, err := d.OpenSession(ctx, req)
		if err != nil {
			t.Fatalf("open %d: %v", i, err)
		}
		defer s.Close(context.Background(), true)
		if i == 1 && s.NativeSessionHandle() != req.Spec.NativeSessionHandle {
			t.Fatal("resume changed identity")
		}
		req.Spec.NativeSessionHandle = s.NativeSessionHandle()
		if out := readTurn(t, ctx, s, pb.RunState_RUN_STATE_SUCCEEDED); out != "fixture-ok" {
			t.Fatalf("unexpected result %q", out)
		}
		if i == 1 {
			result, err := s.Deliver(ctx, "cancel", nil, &pb.DeliverInputCommand{Content: "wait-for-interrupt"})
			if err != nil || !result.GetAccepted() {
				t.Fatalf("deliver %v %v", result, err)
			}
			select {
			case <-ctx.Done():
				t.Fatal("no active model request")
			case <-requestStarted:
			}
			if err := s.Abort(ctx, "abort"); err != nil {
				t.Fatal(err)
			}
			readTurn(t, ctx, s, pb.RunState_RUN_STATE_CANCELLED)
		}
		if state := s.Close(ctx, false); state != pb.CleanupState_CLEANUP_STATE_CONFIRMED {
			t.Fatal(state)
		}
	}
}

func readTurn(t *testing.T, ctx context.Context, s spi.RuntimeSession, want pb.RunState) string {
	t.Helper()
	var out string
	for {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case e, ok := <-s.Events():
			if !ok {
				t.Fatal("unexpected stream end")
			}
			if a := e.GetSemanticEvent(); a.GetKind() == pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA {
				out += a.Text
			}
			if c := e.GetControlEvent(); c.GetKind() == pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED {
				if c.GetRunState() != want {
					t.Fatalf("unexpected outcome %v", c)
				}
				return out
			}
		}
	}
}
