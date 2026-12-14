package bottega

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func fixture(t *testing.T) spi.OpenRequest {
	return spi.OpenRequest{
		ResolvedWorkdir: t.TempDir(), SessionStoreDir: t.TempDir(),
		Spec: &pb.RunSpec{RunId: "run", SessionId: "session", Model: "claude-sonnet-4-6", ApprovalMode: "auto", Prompt: "hello", InputId: "first", ModelProvider: &pb.ModelProviderConfig{
			WireApi: pb.ModelWireAPI_MODEL_WIRE_API_ANTHROPIC_MESSAGES, ApiKey: "local-fixture", BaseUrl: "http://127.0.0.1:1",
		}},
	}
}

func TestNativeBottega(t *testing.T) {
	exe := os.Getenv("AGENTD_TEST_BOTTEGA")
	if exe == "" {
		t.Skip("set AGENTD_TEST_BOTTEGA to the Bottega executable")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 35*time.Second)

	var stage atomic.Int32
	var calls [3]atomic.Int32
	var continued atomic.Bool
	var steered atomic.Bool
	blocked := make(chan struct{}, 1)
	ready := make(chan struct{}, 1)
	proceed := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		index := stage.Load()
		n := calls[index].Add(1)
		raw, err := io.ReadAll(io.LimitReader(r.Body, 2<<20))
		if err != nil || r.URL.Path != "/v1/messages" || !json.Valid(raw) || !strings.Contains(string(raw), "claude-sonnet-4-6") {
			t.Error("unexpected request")
			w.WriteHeader(400)
			return
		}
		if index == 2 {
			select {
			case blocked <- struct{}{}:
			default:
			}
			select {
			case <-r.Context().Done():
			case <-ctx.Done():
			}
			return
		}
		if index == 0 && n == 1 {
			ready <- struct{}{}
			select {
			case <-proceed:
			case <-ctx.Done():
				return
			}
		}
		if index == 0 && strings.Contains(string(raw), "follow-test") {
			steered.Store(true)
		}
		if index == 1 && strings.Contains(string(raw), "received-0") {
			continued.Store(true)
		}
		w.Header().Set("Content-Type", "text/event-stream")
		emit := func(event string, data map[string]any) {
			data["type"] = event
			b, _ := json.Marshal(data)
			fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event, b)
		}
		emit("message_start", map[string]any{"message": map[string]any{"type": "message", "role": "assistant", "id": fmt.Sprintf("m%d-%d", index, n), "model": "claude-sonnet-4-6", "content": []string{}, "usage": map[string]int{"input_tokens": 11, "output_tokens": 0}}})
		reason := "end_turn"
		if n == 1 {
			reason = "tool_use"
			emit("content_block_start", map[string]any{"index": 0, "content_block": map[string]any{"type": "tool_use", "name": "chat_post", "id": fmt.Sprintf("id%d", index), "input": map[string]any{}}})
			emit("content_block_delta", map[string]any{"index": 0, "delta": map[string]string{"type": "input_json_delta", "partial_json": fmt.Sprintf(`{"text":"received-%d"}`, index)}})
			emit("content_block_stop", map[string]any{"index": 0})
		}
		emit("message_delta", map[string]any{"delta": map[string]string{"stop_reason": reason}, "usage": map[string]int{"output_tokens": 3}})
		emit("message_stop", map[string]any{})
	}))
	defer srv.Close()
	defer cancel()
	req := fixture(t)
	req.Spec.ModelProvider.BaseUrl = srv.URL
	d := New(exe)
	for i := 0; i < 2; i++ {
		stage.Store(int32(i))
		s, err := d.OpenSession(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close(context.Background(), true)
		if i == 0 {
			req.Spec.NativeSessionHandle = s.NativeSessionHandle()
			select {
			case <-ready:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			result, err := s.Deliver(ctx, "steer", nil, &pb.DeliverInputCommand{InputId: "s", Content: "follow-test", Mode: pb.DeliveryMode_DELIVERY_MODE_NOW})
			if err != nil || result.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_INJECTED {
				t.Fatalf("steer: %v %v", result, err)
			}
			close(proceed)
		} else if s.NativeSessionHandle() != req.Spec.NativeSessionHandle {
			t.Fatal("wrong handle")
		}
		reply, usage := waitTurn(t, ctx, s, pb.RunState_RUN_STATE_SUCCEEDED)
		if reply != fmt.Sprintf("received-%d", i) || usage.GetInputTokens() != int64(calls[i].Load()*11) {
			t.Fatalf("round %d reply=%q usage=%v calls=%d", i, reply, usage, calls[i].Load())
		}
		if i == 1 {
			stage.Store(2)
			result, err := s.Deliver(ctx, "follow", nil, &pb.DeliverInputCommand{InputId: "final", Content: "please wait", Mode: pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE})
			if err != nil || !result.GetAccepted() {
				t.Fatal("follow", err)
			}
			select {
			case <-blocked:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if err = s.Abort(ctx, "stop"); err != nil {
				t.Fatal(err)
			}
			waitTurn(t, ctx, s, pb.RunState_RUN_STATE_CANCELLED)
		}
		if c := s.Close(ctx, false); c != pb.CleanupState_CLEANUP_STATE_CONFIRMED {
			t.Fatal(c)
		}
		req.Spec.Prompt = "second"
		req.Spec.InputId = "second"
	}
	if !continued.Load() || !steered.Load() {
		t.Fatalf("recovered history=%v steer visible=%v", continued.Load(), steered.Load())
	}
}

func waitTurn(t *testing.T, ctx context.Context, s spi.RuntimeSession, state pb.RunState) (string, *pb.UsageMetrics) {
	t.Helper()
	var text string
	for {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case e, ok := <-s.Events():
			if !ok {
				t.Fatal("closed early")
			}
			if msg := e.GetSemanticEvent(); msg.GetKind() == pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA {
				text += msg.GetText()
			}
			if c := e.GetControlEvent(); c.GetKind() == pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED {
				if c.GetRunState() != state {
					t.Fatalf("unexpected turn state %v", c)
				}
				return text, c.GetUsage()
			}
		}
	}
}
