package pi

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestNativePiLiveEffort(t *testing.T) {
	exe := os.Getenv("AGENTD_TEST_PI_EXECUTABLE")
	if exe == "" {
		t.Skip("set AGENTD_TEST_PI_EXECUTABLE for Pi effort changes")
	}
	home, cwd := t.TempDir(), t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	t.Setenv("PI_OFFLINE", "1")
	dir := filepath.Join(home, ".pi", "agent")
	t.Setenv("PI_CODING_AGENT_DIR", dir)
	model := testModel(t, "", nil)
	defer model.Close()
	var mu sync.Mutex
	var levels []string
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		var request struct {
			Level string `json:"reasoning_effort"`
		}
		if err != nil || json.Unmarshal(raw, &request) != nil {
			t.Error("invalid fixture input")
			w.WriteHeader(400)
			return
		}
		mu.Lock()
		levels = append(levels, request.Level)
		mu.Unlock()
		r.Body = io.NopCloser(bytes.NewReader(raw))
		model.Config.Handler.ServeHTTP(w, r)
	}))
	defer proxy.Close()
	writeFixture(t, filepath.Join(dir, "models.json"), fmt.Sprintf(`{"providers":{"fixture":{"api":"openai-completions","baseUrl":%q,"apiKey":"synthetic-model-secret","models":[{"id":"fixture-model","reasoning":true,"thinkingLevelMap":{"minimal":null}}]}}}`, proxy.URL+"/v1"))
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	d := NewWithSessionStore(exe, t.TempDir())
	s, err := d.OpenSession(ctx, spi.OpenRequest{Spec: &pb.RunSpec{Model: "fixture/fixture-model", ReasoningEffort: "low", Prompt: "Respond with fixture text."}, ResolvedWorkdir: cwd, ScratchDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close(context.Background(), true)
	consumeTestTurn(t, ctx, s, nil)
	handle := s.NativeSessionHandle()
	change := s.(spi.EffortSession)
	high, err := change.SetReasoningEffort(ctx, "high")
	if err != nil || !high.GetAccepted() || high.GetEffectiveReasoningEffort() != "high" {
		t.Fatalf("high: %v, %v", high, err)
	}
	blocked, err := change.SetReasoningEffort(ctx, "minimal")
	if err != nil || blocked.GetAccepted() || blocked.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED {
		t.Fatalf("minimal: %v, %v", blocked, err)
	}
	res, err := s.Deliver(ctx, "second", nil, &pb.DeliverInputCommand{InputId: "next", Mode: pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE, Content: "Respond with fixture text again."})
	if err != nil || !res.GetAccepted() {
		t.Fatalf("next turn: %v, %v", res, err)
	}
	consumeTestTurn(t, ctx, s, nil)
	var after effortState
	if err := s.(*session).call(ctx, request{Type: "get_state"}, nil, &after); err != nil || after.Level != "high" || handle == "" || s.NativeSessionHandle() != handle {
		t.Fatalf("state after next turn: %q, %v", after.Level, err)
	}
	mu.Lock()
	defer mu.Unlock()
	if !slices.Equal(levels, []string{"low", "high"}) {
		t.Fatalf("wire levels %q", levels)
	}
}
