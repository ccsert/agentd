package codex

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

// Verify the actual model input after a cold fork. Testing thread IDs alone
// would also pass when an older server silently ignores the anchor field.
func TestNativeCodexForkAnchor(t *testing.T) {
	exe, _ := isolateNativeCodex(t)
	cwd := t.TempDir()
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	var checked, resumed atomic.Bool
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
		writeMCPResponse(w, "resp_fixture", `{"id":"msg_fixture","type":"message","role":"assistant","content":[{"type":"output_text","text":"fixture complete"}]}`)
	}))
	defer api.Close()
	provider := &pb.ModelProviderConfig{ProviderId: "fixture", BaseUrl: api.URL + "/v1", ApiKey: "fixture", WireApi: pb.ModelWireAPI_MODEL_WIRE_API_OPENAI_RESPONSES}
	driver := NewWithSessionStore(exe, t.TempDir())
	turn := func(input, handle, anchor string) (string, string) {
		t.Helper()
		s, err := driver.OpenSession(ctx, spi.OpenRequest{ResolvedWorkdir: cwd, Spec: &pb.RunSpec{Model: "example", ModelProvider: provider, Prompt: input, NativeSessionHandle: handle, ForkSession: anchor != "", ForkAnchor: anchor}})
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
