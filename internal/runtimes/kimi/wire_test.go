package kimi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"golang.org/x/net/websocket"
)

func TestCompatibility(t *testing.T) {
	for version, want := range map[string]bool{"0.39.1": false, "2.0.0": false, "2.6.9": false, "2.7.1": false, "2.7.2": false, "2.7.3": true, "2.9.-1": false, "2.10.0": true, "3.0.0": false, "2.10.0-preview": false, "": false} {
		if compatible(version) != want {
			t.Errorf("unexpected version selection %q", version)
		}
	}
	for _, line := range []string{`{"token":"private","kimi_agent_protocol_version":"0.9.0"}`, `{"token":"private","kimi_agent_protocol_version":"1.0.0","origin":"http://example.com:3","ws_url":"ws://example.com:3/api/v1/ws"}`, `{"token":"private","kimi_agent_protocol_version":"1.0.0","origin":"http://127.0.0.1:4","ws_url":"ws://127.0.0.1:5/api/v1/ws"}`} {
		if _, err := connect(t.Context(), []byte(line), spi.OpenRequest{}); err == nil || strings.Contains(err.Error(), "private") {
			t.Errorf("bad banner error %v", err)
		}
	}
}

func TestKAPProfileAndSubagent(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	dir := t.TempDir()
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/meta", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer fixture" {
			t.Error("missing KAP bearer")
		}
		fmt.Fprint(w, `{"code":0,"data":{"product":"kimi-code-cli","server_version":"2.10.0","kimi_agent_protocol_version":"1.0.0","capabilities":{"websocket":true}}}`)
	})
	mux.HandleFunc("/api/v1/models", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"code":0,"data":{"items":[{"model":"__kimi_env_model__","provider":"__kimi_env__"}]}}`)
	})
	mux.HandleFunc("/api/v1/sessions", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, `{"code":0,"data":{"id":"abc","cwd":%q}}`, dir)
	})
	mux.HandleFunc("/api/v1/sessions/abc/prompts", func(w http.ResponseWriter, r *http.Request) {
		var p struct {
			ID string `json:"prompt_id"`
		}
		if json.NewDecoder(r.Body).Decode(&p) != nil || p.ID == "" {
			t.Error("missing prompt id")
		}
		fmt.Fprintf(w, `{"code":0,"data":{"prompt_id":%q,"status":"running"}}`, p.ID)
	})
	mux.HandleFunc("/api/v1/sessions/abc/prompts/{id}", func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.PathValue("id"), ":abort") {
			t.Error("wrong abort endpoint")
		}
		fmt.Fprint(w, `{"code":0,"data":{}}`)
	})
	subscribed := make(chan bool, 1)
	mux.Handle("/api/v1/ws", websocket.Handler(func(ws *websocket.Conn) {
		_ = ws.SetDeadline(time.Now().Add(5 * time.Second))
		for _, agent := range []string{"main", "child"} {
			var cmd struct {
				RequestID string   `json:"request_id"`
				Agents    []string `json:"agent_ids"`
			}
			if websocket.JSON.Receive(ws, &cmd) != nil || len(cmd.Agents) != 1 || cmd.Agents[0] != agent || cmd.RequestID == "" {
				subscribed <- false
				return
			}
			if agent == "main" {
				_ = websocket.JSON.Send(ws, object{"type": "response", "code": 0, "request_id": cmd.RequestID})
				_ = websocket.JSON.Send(ws, object{"type": "agent", "session_id": "abc", "agent_id": "main", "model": "__kimi_env_model__", "permission_mode": "yolo"})
			}
		}
		subscribed <- true
	}))
	server := httptest.NewServer(mux)
	defer server.Close()
	banner, _ := json.Marshal(object{"origin": server.URL, "ws_url": "ws" + strings.TrimPrefix(server.URL, "http") + "/api/v1/ws", "token": "fixture", "kimi_agent_protocol_version": "1.0.0"})
	a, err := connect(ctx, banner, spi.OpenRequest{ResolvedWorkdir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer a.close()
	s := &session{api: a, paths: map[string][]string{"main": nil}, items: map[string]string{}, events: make(chan *pb.RecordEnvelope, 64)}
	if err = s.submit(ctx, &input{id: "first", text: "hi"}); err != nil {
		t.Fatal(err)
	}
	if err = s.submit(ctx, &input{}); !errors.Is(err, errBusy) {
		t.Errorf("expected busy, got %v", err)
	}
	if err = s.Abort(ctx, "test"); err != nil {
		t.Fatal(err)
	}
	for _, src := range []string{
		`{"type":"turn.started","agent_id":"main","turn":{"kind":"agent","turn_id":"t1"}}`,
		`{"type":"task","agent_id":"main","kind":"subagent","status":"running","child_agent_id":"child","parent_tool_call_id":"call"}`,
		`{"type":"item.started","agent_id":"child","item":{"type":"assistant_message","item_id":"i","text":"child"}}`,
		`{"type":"turn.ended","agent_id":"child","turn":{"turn_id":"t2","outcome":"completed"}}`,
		`{"type":"item.started","agent_id":"main","item":{"type":"assistant_message","item_id":"i","text":"main"}}`,
		`{"type":"item.delta","agent_id":"main","item_id":"i","field":"text","delta":"!"}`,
		`{"type":"turn.ended","agent_id":"main","turn":{"turn_id":"t1","outcome":"interrupted","usage":{"input_other":50,"output":5}}}`,
	} {
		var f frame
		if err := json.Unmarshal([]byte(src), &f); err != nil {
			t.Fatal(err)
		}
		f.Session = "abc"
		if !s.project(f, []byte(src)) {
			t.Fatal("projection refused")
		}
	}
	select {
	case ok := <-subscribed:
		if !ok {
			t.Fatal("wrong subscriptions")
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	var main, child string
	var links, ends, usage int
	for len(s.events) > 0 {
		r := <-s.events
		e, c := r.GetSemanticEvent(), r.GetControlEvent()
		if e.GetChildSessionId() == "child" && e.GetToolCallId() == "call" {
			links++
		}
		if e.GetKind() == pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA {
			if len(r.AgentPath) == 1 && r.AgentPath[0] == "child" {
				child += e.Text
			} else {
				main += e.Text
			}
		}
		if c.GetKind() == pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED {
			ends++
			if c.RunState != pb.RunState_RUN_STATE_CANCELLED {
				t.Fatal("wrong outcome")
			}
		}
		if c.GetUsage().GetInputTokens() == 50 {
			usage++
		}
	}
	if main != "main!" || child != "child" || links != 1 || ends != 1 || usage != 1 {
		t.Fatal(main, child, links, ends, usage)
	}
}
