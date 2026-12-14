package kimi

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestUpstream(t *testing.T) {
	path := os.Getenv("AGENTD_TEST_KIMI_NATIVE")
	if path == "" {
		t.Skip("set AGENTD_TEST_KIMI_NATIVE to the official Kimi executable")
	}
	model := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" {
			t.Errorf("unexpected endpoint %s", r.URL.Path)
			http.Error(w, "bad endpoint", 400)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, `data: {"id":"chatcmpl-123","object":"chat.completion.chunk","created":123,"model":"fixture","choices":[{"index":0,"delta":{"role":"assistant","content":"hello"},"finish_reason":null}]}

data: {"id":"chatcmpl-123","object":"chat.completion.chunk","created":123,"model":"fixture","choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":10,"completion_tokens":1,"total_tokens":11}}

data: [DONE]

`)
	}))
	defer model.Close()
	d := New(path)
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	defer cancel()
	desc, err := d.Probe(ctx, pb.ProbeLevel_PROBE_LEVEL_LOCAL)
	if err != nil || !compatible(desc.Version) {
		t.Fatalf("probe failed %v %v", desc, err)
	}
	t.Log("Kimi CLI", desc.Version)
	req := fixtureRequest(t)
	req.Spec.ModelProvider.BaseUrl = model.URL + "/v1"
	s, err := d.OpenSession(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if c := s.Close(context.Background(), true); c != pb.CleanupState_CLEANUP_STATE_CONFIRMED {
			t.Error(c)
		}
	}()
	var text string
	for {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case r, ok := <-s.Events():
			if !ok {
				t.Fatal("early close")
			}
			if e := r.GetSemanticEvent(); e.GetKind() == pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA {
				text += e.GetText()
			}
			if c := r.GetControlEvent(); c.GetKind() == pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED {
				if c.GetRunState() != pb.RunState_RUN_STATE_SUCCEEDED || text != "hello" {
					t.Fatalf("text %q, end %v", text, c)
				}
				return
			}
		}
	}
}

func fixtureRequest(t *testing.T) spi.OpenRequest {
	return spi.OpenRequest{
		Spec: &pb.RunSpec{
			RunId: "run", SessionId: "session", Model: "fixture", Prompt: "hello", ApprovalMode: "auto",
			ModelProvider: &pb.ModelProviderConfig{
				WireApi: pb.ModelWireAPI_MODEL_WIRE_API_OPENAI_CHAT, BaseUrl: "http://127.0.0.1:1/v1", ApiKey: "fixture-only",
			},
		},
		ResolvedWorkdir: t.TempDir(), ScratchDir: t.TempDir(),
	}
}

func TestRejectedOptions(t *testing.T) {
	for name, change := range map[string]func(*pb.RunSpec){
		"schema":       func(s *pb.RunSpec) { s.OutputSchemaJson = "{}" },
		"strict":       func(s *pb.RunSpec) { s.StrictOutputSchema = true },
		"anchor":       func(s *pb.RunSpec) { s.ForkAnchor = "turn" },
		"approval":     func(s *pb.RunSpec) { s.ApprovalMode = "" },
		"resume":       func(s *pb.RunSpec) { s.NativeSessionHandle = "old" },
		"fork":         func(s *pb.RunSpec) { s.ForkSession = true },
		"instructions": func(s *pb.RunSpec) { s.SystemInstructions = "system" },
		"mcp":          func(s *pb.RunSpec) { s.McpServers = []*pb.McpServerSpec{{}} },
		"user":         func(s *pb.RunSpec) { s.UserConfigurationMode = "include" },
		"credentials":  func(s *pb.RunSpec) { s.RunCredentials = map[string]string{"KEY": "fixture"} },
		"wire":         func(s *pb.RunSpec) { s.ModelProvider.WireApi = pb.ModelWireAPI_MODEL_WIRE_API_OPENAI_RESPONSES },
		"headers":      func(s *pb.RunSpec) { s.ModelProvider.Headers = map[string]string{"KEY": "fixture"} },
		"image":        func(s *pb.RunSpec) { s.InputParts = []*pb.InputPart{{Kind: "image"}} },
	} {
		t.Run(name, func(t *testing.T) {
			req := fixtureRequest(t)
			change(req.Spec)
			_, err := New("missing-kimi").OpenSession(t.Context(), req)
			if e, ok := err.(*spi.StartupError); !ok || e.Code != pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION {
				t.Fatalf("unsupported option should fail before launch: %v", err)
			}
		})
	}
}
