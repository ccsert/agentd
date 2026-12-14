package droid

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/google/uuid"
)

func TestDroidPeer(t *testing.T) {
	if os.Getenv("AGENTD_DROID_PEER") != "1" {
		return
	}
	decode := json.NewDecoder(os.Stdin)
	encode := json.NewEncoder(os.Stdout)
	send := func(m fields) {
		m["jsonrpc"] = "2.0"
		m["factoryApiVersion"] = "1.0.0"
		if encode.Encode(m) != nil {
			os.Exit(3)
		}
	}
	note := func(n fields) {
		send(fields{"type": "notification", "method": "droid.session_notification", "params": fields{"notification": n}})
	}
	var turn string
	for {
		var m struct {
			Method, ID string
			Params     struct{ AutonomyLevel, AutonomyMode, MessageID string }
			Result     struct{ SelectedOption string }
		}
		if decode.Decode(&m) != nil {
			os.Exit(0)
		}
		reply := func(r fields) { send(fields{"type": "response", "id": m.ID, "result": r}) }
		switch m.Method {
		case "droid.initialize_session":
			if m.Params.AutonomyMode != "normal" || m.Params.AutonomyLevel != "off" {
				os.Exit(1)
			}
			reply(fields{"sessionId": uuid.NewString(), "settings": fields{"autonomyLevel": "off", "autonomyMode": "normal"}})
		case "droid.add_user_message":
			turn = m.Params.MessageID
			reply(fields{})
			note(fields{"type": "agent_turn_completed", "turnId": "stale", "reason": "completed"})
			send(fields{"type": "request", "method": "droid.request_permission", "id": "reused", "params": fields{
				"options":  []fields{{"value": "proceed_once"}, {"value": "cancel"}},
				"toolUses": []fields{{"toolUse": fields{"name": "Read", "id": "tool", "input": fields{"path": "local.txt"}}}},
			}})
		case "":
			if m.ID != "reused" {
				os.Exit(2)
			}
			note(fields{"type": "tool_call", "toolUse": fields{"name": "Read", "id": "tool", "input": fields{"path": "local.txt"}}})
			note(fields{"type": "tool_result", "toolUseId": "tool", "content": "mock result"})
			note(fields{"type": "assistant_text_delta", "turnId": turn, "textDelta": m.Result.SelectedOption})
			note(fields{"type": "agent_turn_completed", "turnId": turn, "reason": "completed", "tokenUsage": fields{"inputTokens": 27, "outputTokens": 5}})
		}
	}
}

func peer(t *testing.T, mode string) (context.Context, spi.RuntimeSession) {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	d := New(exe)
	d.prefix = []string{"-test.run=^TestDroidPeer$", "--"}
	d.env = append(os.Environ(), "AGENTD_DROID_PEER=1")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	s, err := d.OpenSession(ctx, spi.OpenRequest{ResolvedWorkdir: t.TempDir(), Spec: &pb.RunSpec{ApprovalMode: mode, Prompt: "hello"}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		closeCtx, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if s.Close(closeCtx, false) != pb.CleanupState_CLEANUP_STATE_CONFIRMED {
			t.Error("process cleanup not confirmed")
		}
	})
	return ctx, s
}

func TestHostApproval(t *testing.T) {
	ctx, s := peer(t, "ask")
	var previous string
	for i, want := range []string{"proceed_once", "cancel"} {
		if i == 1 {
			r, err := s.Deliver(ctx, "second", nil, &pb.DeliverInputCommand{Content: "hello again"})
			if err != nil || !r.GetAccepted() {
				t.Fatalf("deliver: %v %v", r, err)
			}
		}
		var request *pb.InteractionRequest
		for request == nil {
			select {
			case rec, ok := <-s.Events():
				if !ok {
					t.Fatal("prompt missing")
				}
				request = rec.GetControlEvent().GetInteraction()
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}
		if request.RequestId == "" || request.RequestId == previous || !strings.Contains(request.Prompt, "Read") {
			t.Fatalf("missing unique approval: %v", request)
		}
		previous = request.RequestId
		busy, err := s.Deliver(ctx, "busy", nil, &pb.DeliverInputCommand{Content: "reject"})
		if err != nil || busy.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_BUSY {
			t.Fatal("overlapping input")
		}
		answer := &pb.AnswerInteractionCommand{RequestId: previous, Approved: i == 0}
		if err := s.AnswerInteraction(ctx, answer); err != nil {
			t.Fatal(err)
		}
		if err := s.AnswerInteraction(ctx, answer); err == nil {
			t.Fatal("double reply")
		}
		if text := readTurn(t, ctx, s, pb.RunState_RUN_STATE_SUCCEEDED); text != want {
			t.Fatalf("got %q", text)
		}
	}
}

func TestAutoAndUnattended(t *testing.T) {
	for mode, want := range map[string]string{"auto": "proceed_once", "unattended": "cancel"} {
		t.Run(mode, func(t *testing.T) {
			ctx, s := peer(t, mode)
			if text := readTurn(t, ctx, s, pb.RunState_RUN_STATE_SUCCEEDED); text != want {
				t.Fatal(text)
			}
		})
	}
}

func TestUnsupportedBeforeStart(t *testing.T) {
	dir := t.TempDir()
	for _, spec := range []*pb.RunSpec{
		{ApprovalMode: "auto_safe"}, {UserQuestionsMode: "host"}, {UserConfigurationMode: "exclude"},
		{ModelProvider: &pb.ModelProviderConfig{}}, {McpServers: []*pb.McpServerSpec{{}}}, {ForkSession: true}, {OutputSchemaJson: "{}"}, {InputParts: []*pb.InputPart{{Kind: "image"}}},
		{NativeSessionHandle: "bad"}, {NativeSessionHandle: uuid.NewString(), SystemInstructions: "override"},
	} {
		_, err := New("missing-droid").OpenSession(t.Context(), spi.OpenRequest{ResolvedWorkdir: dir, Spec: spec})
		var startup *spi.StartupError
		if !errors.As(err, &startup) || startup.Code != pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION {
			t.Errorf("invalid refusal: %v", err)
		}
	}
}

func TestConfirmReadback(t *testing.T) {
	dir := t.TempDir()
	for _, r := range []fields{
		{"cwd": dir, "settings": fields{"autonomyMode": "auto-medium", "autonomyLevel": "medium"}},
		{"cwd": dir, "settings": fields{"autonomyMode": "normal", "autonomyLevel": "off", "modelId": "wrong"}},
		{"cwd": t.TempDir(), "settings": fields{"autonomyMode": "normal", "autonomyLevel": "off", "modelId": "wanted"}},
		{"cwd": dir, "isAgentLoopInProgress": true, "settings": fields{"autonomyMode": "normal", "autonomyLevel": "off", "modelId": "wanted"}},
	} {
		s := newSession(spi.OpenRequest{ResolvedWorkdir: dir, Spec: &pb.RunSpec{Model: "wanted", NativeSessionHandle: uuid.NewString()}})
		data, _ := json.Marshal(r)
		if s.confirm(message{Result: data}) == nil {
			t.Fatal("invalid resume accepted")
		}
	}
}

func TestDeclineMissingOneTimeOption(t *testing.T) {
	s := newSession(spi.OpenRequest{Spec: &pb.RunSpec{ApprovalMode: "auto"}})
	s.turn = "active"
	err := s.receive(`{"jsonrpc":"2.0","factoryApiVersion":"1.0.0","type":"request","method":"droid.request_permission","id":"id","params":{"options":[{"value":"proceed_always"},{"value":"cancel"}],"toolUses":[{"toolUse":{"id":"tool","name":"Read","input":{}}}]}}`)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case data := <-s.writes:
		if !strings.Contains(string(data), `"selectedOption":"cancel"`) {
			t.Fatal("standing approval accepted")
		}
	default:
		t.Fatal("missing denial")
	}
}

func TestRejectMalformedFrame(t *testing.T) {
	s := newSession(spi.OpenRequest{Spec: &pb.RunSpec{}})
	if s.receive("false") == nil || s.receive(`{"jsonrpc":"2.0","type":"notification"}`) == nil {
		t.Fatal("malformed message accepted")
	}
}
