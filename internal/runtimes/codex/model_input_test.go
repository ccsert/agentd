package codex

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

type modelSwitchTurn struct {
	Model        string `json:"model"`
	Effort       string `json:"effort"`
	ServiceTier  string `json:"serviceTier"`
	Text         string `json:"text"`
	OutputSchema string `json:"outputSchema,omitempty"`
}

func (s *fakeServer) modelSwitchSession(msg rpcMessage) {
	switch msg.Method {
	case "thread/start":
		var p threadParams
		if err := json.Unmarshal(msg.Params, &p); err != nil {
			s.t.Fatalf("bad thread/start request: %s", msg.Params)
		}
		model := p.Model
		if model == "" {
			model = "server-default"
		}
		s.reply(msg.ID, map[string]any{
			"thread": map[string]string{"id": "root"},
			"model":  model,
		})
	case "turn/start":
		var p struct {
			ThreadID     string
			Model        string
			Effort       string
			ServiceTier  string
			OutputSchema json.RawMessage
			Input        []struct{ Type, Text string }
		}
		if err := json.Unmarshal(msg.Params, &p); err != nil || p.ThreadID != "root" || len(p.Input) != 1 || s.active != "" {
			s.t.Fatalf("bad turn/start request: %s", msg.Params)
		}
		text := p.Input[0].Text
		switch {
		case text == "reject-rpc":
			s.send(rpcMessage{ID: msg.ID, Error: &rpcError{Code: -32602, Message: "unsupported model"}})
			return
		case text == "missing-turn-id":
			s.reply(msg.ID, map[string]any{"turn": map[string]string{}})
			return
		case text == "drop-reply":
			// Leave the request unanswered so the outcome is ambiguous.
			return
		}
		s.turns++
		s.active = fmt.Sprintf("turn-%d", s.turns)
		turn := map[string]string{"id": s.active, "status": "inProgress"}
		s.notify("turn/started", map[string]any{"threadId": "root", "turn": turn})
		// Emit usage before the turn/start RPC response when requested.
		if strings.HasPrefix(text, "early-usage") {
			s.notify("thread/tokenUsage/updated", map[string]any{
				"threadId": "root",
				"turnId":   s.active,
				"tokenUsage": map[string]any{
					"total": map[string]int{"inputTokens": 7, "outputTokens": 3},
				},
			})
		}
		s.reply(msg.ID, map[string]any{"turn": turn})
		if text == "hold-busy" {
			return
		}
		if !strings.HasPrefix(text, "early-usage") {
			s.notify("thread/tokenUsage/updated", map[string]any{
				"threadId": "root",
				"turnId":   s.active,
				"tokenUsage": map[string]any{
					"total": map[string]int{"inputTokens": 5, "outputTokens": 2},
				},
			})
		}
		// Encode the observed turn/start options into an assistant delta so tests
		// can assert exact wire values without side-channel files.
		encoded, err := json.Marshal(modelSwitchTurn{
			Model: p.Model, Effort: p.Effort, ServiceTier: p.ServiceTier, Text: text, OutputSchema: string(p.OutputSchema),
		})
		if err != nil {
			s.t.Fatal(err)
		}
		s.delta("item/agentMessage/delta", "root", s.active, "opts", string(encoded))
		s.finish("completed")
	case "turn/interrupt":
		s.reply(msg.ID, struct{}{})
		s.finish("interrupted")
	default:
		s.t.Fatalf("unexpected request in model-switch scenario: %+v", msg)
	}
}

func readObservedTurn(t *testing.T, r *eventReader, turnID string) (modelSwitchTurn, string) {
	t.Helper()
	delta := r.find(func(rec *pb.RecordEnvelope) bool {
		return rec.GetTurnId() == turnID &&
			rec.GetSemanticEvent().GetKind() == pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA
	}).GetSemanticEvent().GetText()
	var got modelSwitchTurn
	if err := json.Unmarshal([]byte(delta), &got); err != nil {
		t.Fatalf("decode observed turn %s (%q): %v", turnID, delta, err)
	}
	usage := r.control(pb.ControlEventKind_CONTROL_EVENT_KIND_USAGE_REPORTED, turnID).GetControlEvent().GetUsage()
	r.control(pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, turnID)
	return got, usage.GetModelId()
}

func deliverModel(t *testing.T, s *session, id, text string, mode pb.DeliveryMode, opts *pb.TurnModelOptions) (*pb.CommandResult, error) {
	t.Helper()
	return s.DeliverModelInput(t.Context(), "cmd-"+id, &pb.ActorRef{ActorId: "sender"}, &pb.DeliverInputCommand{
		InputId: id, Content: text, Mode: mode,
	}, opts)
}

func TestCodexDeliverModelInputSuccessAndInheritance(t *testing.T) {
	s := openFake(t, fakeDriver(t, "model-switch"), &pb.RunSpec{
		RunId: "run", SessionId: "session", Model: "model-a",
	}, nil).(*session)
	r := &eventReader{t: t, ch: s.Events()}
	r.control(pb.ControlEventKind_CONTROL_EVENT_KIND_SESSION_OPENED, "")
	if s.NativeSessionHandle() != "root" {
		t.Fatalf("native handle = %q, want root", s.NativeSessionHandle())
	}

	// Switch model, effort, and serviceTier with usage arriving before the RPC reply.
	res, err := deliverModel(t, s, "switch-1", "early-usage-1", pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE, &pb.TurnModelOptions{
		Model: "model-b", ReasoningEffort: "high", ServiceTier: "priority",
	})
	if err != nil || res.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_STARTED || !res.GetAccepted() {
		t.Fatalf("switch-1: res=%v err=%v", res, err)
	}
	got, usageModel := readObservedTurn(t, r, "turn-1")
	want := modelSwitchTurn{Model: "model-b", Effort: "high", ServiceTier: "priority", Text: "early-usage-1"}
	if got != want || usageModel != "model-b" {
		t.Fatalf("turn-1 got=%+v usageModel=%q, want=%+v", got, usageModel, want)
	}
	if s.NativeSessionHandle() != "root" {
		t.Fatalf("thread changed after switch: %q", s.NativeSessionHandle())
	}

	// Normal subsequent Deliver inherits model, effort, and serviceTier.
	normalRes, err := s.Deliver(t.Context(), "cmd-normal", &pb.ActorRef{ActorId: "sender"}, &pb.DeliverInputCommand{
		InputId: "normal", Content: "follow-up", Mode: pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE,
	})
	if err != nil || normalRes.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_STARTED {
		t.Fatalf("normal deliver: res=%v err=%v", normalRes, err)
	}
	got, usageModel = readObservedTurn(t, r, "turn-2")
	want = modelSwitchTurn{Model: "model-b", Effort: "high", ServiceTier: "priority", Text: "follow-up"}
	if got != want || usageModel != "model-b" {
		t.Fatalf("turn-2 got=%+v usageModel=%q, want=%+v", got, usageModel, want)
	}

	// Switch to another model and lower effort while keeping priority.
	res, err = deliverModel(t, s, "switch-2", "second-switch", pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE, &pb.TurnModelOptions{
		Model: "model-c", ReasoningEffort: "low", ServiceTier: "priority",
	})
	if err != nil || res.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_STARTED {
		t.Fatalf("switch-2: res=%v err=%v", res, err)
	}
	got, usageModel = readObservedTurn(t, r, "turn-3")
	want = modelSwitchTurn{Model: "model-c", Effort: "low", ServiceTier: "priority", Text: "second-switch"}
	if got != want || usageModel != "model-c" {
		t.Fatalf("turn-3 got=%+v usageModel=%q, want=%+v", got, usageModel, want)
	}
}

func TestCodexDeliverModelInputDefaultModelSession(t *testing.T) {
	s := openFake(t, fakeDriver(t, "model-switch"), &pb.RunSpec{
		RunId: "run", SessionId: "session",
	}, nil).(*session)
	r := &eventReader{t: t, ch: s.Events()}
	r.control(pb.ControlEventKind_CONTROL_EVENT_KIND_SESSION_OPENED, "")

	// No explicit model yet: effort-only update is allowed without forcing model reset.
	res, err := deliverModel(t, s, "effort-only", "first", pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE, &pb.TurnModelOptions{
		ReasoningEffort: "medium",
	})
	if err != nil || res.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_STARTED {
		t.Fatalf("effort-only: res=%v err=%v", res, err)
	}
	got, usageModel := readObservedTurn(t, r, "turn-1")
	if got.Model != "" || got.Effort != "medium" || usageModel != "server-default" {
		t.Fatalf("turn-1 got=%+v usageModel=%q", got, usageModel)
	}

	// Explicitly switch model afterwards.
	res, err = deliverModel(t, s, "explicit-model", "second", pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE, &pb.TurnModelOptions{
		Model: "model-x", ReasoningEffort: "high",
	})
	if err != nil || res.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_STARTED {
		t.Fatalf("explicit-model: res=%v err=%v", res, err)
	}
	got, usageModel = readObservedTurn(t, r, "turn-2")
	if got.Model != "model-x" || got.Effort != "high" || usageModel != "model-x" || len(got.OutputSchema) != 0 {
		t.Fatalf("turn-2 got=%+v usageModel=%q", got, usageModel)
	}
}

func TestCodexTurnStartPassesOutputSchema(t *testing.T) {
	const rawSchema = `{ "type": "object", "required": ["verdict"], "properties": { "verdict": { "type": "string" } } }`
	const compactSchema = `{"type":"object","required":["verdict"],"properties":{"verdict":{"type":"string"}}}`
	s := openFake(t, fakeDriver(t, "model-switch"), &pb.RunSpec{
		RunId: "run", SessionId: "session", Prompt: "hello", OutputSchemaJson: rawSchema,
	}, nil).(*session)
	r := &eventReader{t: t, ch: s.Events()}
	r.control(pb.ControlEventKind_CONTROL_EVENT_KIND_SESSION_OPENED, "")
	got, _ := readObservedTurn(t, r, "turn-1")
	if string(got.OutputSchema) != compactSchema {
		t.Fatalf("outputSchema = %q, want %q", string(got.OutputSchema), compactSchema)
	}
}

func TestCodexDeliverModelInputPreSendRejections(t *testing.T) {
	s := openFake(t, fakeDriver(t, "model-switch"), &pb.RunSpec{
		RunId: "run", SessionId: "session", Model: "model-a", ReasoningEffort: "high", ServiceTier: "priority",
	}, nil).(*session)
	r := &eventReader{t: t, ch: s.Events()}
	r.control(pb.ControlEventKind_CONTROL_EVENT_KIND_SESSION_OPENED, "")

	// nil opts returns an error without calling turn/start.
	if res, err := deliverModel(t, s, "nil-opts", "nope", pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE, nil); res != nil || err == nil {
		t.Fatalf("nil opts: res=%v err=%v", res, err)
	}

	rejects := []struct {
		name string
		mode pb.DeliveryMode
		opts *pb.TurnModelOptions
	}{
		{"mode-unspecified", pb.DeliveryMode_DELIVERY_MODE_UNSPECIFIED, &pb.TurnModelOptions{Model: "model-b", ReasoningEffort: "high", ServiceTier: "priority"}},
		{"mode-now", pb.DeliveryMode_DELIVERY_MODE_NOW, &pb.TurnModelOptions{Model: "model-b", ReasoningEffort: "high", ServiceTier: "priority"}},
		{"mode-after-turn", pb.DeliveryMode_DELIVERY_MODE_AFTER_TURN, &pb.TurnModelOptions{Model: "model-b", ReasoningEffort: "high", ServiceTier: "priority"}},
		{"mode-interrupt", pb.DeliveryMode_DELIVERY_MODE_INTERRUPT, &pb.TurnModelOptions{Model: "model-b", ReasoningEffort: "high", ServiceTier: "priority"}},
		{"bad-service-tier", pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE, &pb.TurnModelOptions{Model: "model-b", ReasoningEffort: "high", ServiceTier: "fast"}},
		{"model-whitespace", pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE, &pb.TurnModelOptions{Model: " model-b", ReasoningEffort: "high", ServiceTier: "priority"}},
		{"model-control", pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE, &pb.TurnModelOptions{Model: "model\nb", ReasoningEffort: "high", ServiceTier: "priority"}},
		{"effort-whitespace", pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE, &pb.TurnModelOptions{Model: "model-b", ReasoningEffort: "high ", ServiceTier: "priority"}},
		{"disable-priority", pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE, &pb.TurnModelOptions{Model: "model-b", ReasoningEffort: "high", ServiceTier: ""}},
		{"reset-effort", pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE, &pb.TurnModelOptions{Model: "model-b", ReasoningEffort: "", ServiceTier: "priority"}},
		{"reset-model", pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE, &pb.TurnModelOptions{Model: "", ReasoningEffort: "high", ServiceTier: "priority"}},
	}
	for _, tc := range rejects {
		t.Run(tc.name, func(t *testing.T) {
			res, err := deliverModel(t, s, tc.name, "should-not-send", tc.mode, tc.opts)
			if err != nil || res.GetAccepted() || res.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED ||
				res.GetFailure().GetCode() != pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION {
				t.Fatalf("%s: res=%v err=%v", tc.name, res, err)
			}
		})
	}

	// None of the rejected calls should have started a turn or altered the session options.
	normalRes, err := s.Deliver(t.Context(), "cmd-after-rejects", &pb.ActorRef{ActorId: "sender"}, &pb.DeliverInputCommand{
		InputId: "after-rejects", Content: "still-original", Mode: pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE,
	})
	if err != nil || normalRes.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_STARTED {
		t.Fatalf("after rejects deliver: res=%v err=%v", normalRes, err)
	}
	got, usageModel := readObservedTurn(t, r, "turn-1")
	if got.Model != "" || got.Effort != "high" || got.ServiceTier != "priority" || usageModel != "model-a" {
		t.Fatalf("turn-1 got=%+v usageModel=%q", got, usageModel)
	}
}

func TestCodexDeliverModelInputBusyAndPostSendErrors(t *testing.T) {
	t.Run("rpc-error-never-unsupported-and-preserves-state", func(t *testing.T) {
		s := openFake(t, fakeDriver(t, "model-switch"), &pb.RunSpec{
			RunId: "run", SessionId: "session", Model: "model-a", ReasoningEffort: "high", ServiceTier: "priority",
		}, nil).(*session)
		r := &eventReader{t: t, ch: s.Events()}
		r.control(pb.ControlEventKind_CONTROL_EVENT_KIND_SESSION_OPENED, "")

		res, err := deliverModel(t, s, "rpc-fail", "reject-rpc", pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE, &pb.TurnModelOptions{
			Model: "model-bad", ReasoningEffort: "low", ServiceTier: "priority",
		})
		if err != nil || res.GetAccepted() || res.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_FAILED {
			t.Fatalf("rpc failure: res=%v err=%v", res, err)
		}
		if res.GetDeliveryStatus() == pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED {
			t.Fatal("post-send RPC rejection must not return unsupported")
		}

		// Session remains healthy with original model, effort, and serviceTier.
		normalRes, err := s.Deliver(t.Context(), "cmd-recover", &pb.ActorRef{ActorId: "sender"}, &pb.DeliverInputCommand{
			InputId: "recover", Content: "still-a", Mode: pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE,
		})
		if err != nil || normalRes.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_STARTED {
			t.Fatalf("recover deliver: res=%v err=%v", normalRes, err)
		}
		got, usageModel := readObservedTurn(t, r, "turn-1")
		if got.Effort != "high" || got.ServiceTier != "priority" || usageModel != "model-a" {
			t.Fatalf("turn-1 got=%+v usageModel=%q", got, usageModel)
		}
	})

	t.Run("missing-turn-id-never-unsupported", func(t *testing.T) {
		s := openFake(t, fakeDriver(t, "model-switch"), &pb.RunSpec{
			RunId: "run", SessionId: "session", Model: "model-a",
		}, nil).(*session)
		res, err := deliverModel(t, s, "missing-id", "missing-turn-id", pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE, &pb.TurnModelOptions{
			Model: "model-b",
		})
		if err != nil || res.GetAccepted() || res.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_FAILED {
			t.Fatalf("missing turn ID: res=%v err=%v", res, err)
		}
	})

	t.Run("unanswered-turn-start-never-unsupported", func(t *testing.T) {
		s := openFake(t, fakeDriver(t, "model-switch"), &pb.RunSpec{
			RunId: "run", SessionId: "session", Model: "model-a",
		}, nil).(*session)
		ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
		defer cancel()
		res, err := s.DeliverModelInput(ctx, "cmd-drop", &pb.ActorRef{ActorId: "sender"}, &pb.DeliverInputCommand{
			InputId: "drop", Content: "drop-reply", Mode: pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE,
		}, &pb.TurnModelOptions{Model: "model-b"})
		if err != nil || res.GetAccepted() || res.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_FAILED {
			t.Fatalf("dropped reply: res=%v err=%v", res, err)
		}
	})

	t.Run("busy-and-concurrent-race", func(t *testing.T) {
		s := openFake(t, fakeDriver(t, "model-switch"), &pb.RunSpec{
			RunId: "run", SessionId: "session", Model: "model-a",
		}, nil).(*session)
		r := &eventReader{t: t, ch: s.Events()}
		r.control(pb.ControlEventKind_CONTROL_EVENT_KIND_SESSION_OPENED, "")

		// Start a turn that stays active.
		res, err := s.Deliver(t.Context(), "cmd-hold", &pb.ActorRef{ActorId: "sender"}, &pb.DeliverInputCommand{
			InputId: "hold", Content: "hold-busy", Mode: pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE,
		})
		if err != nil || res.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_STARTED {
			t.Fatalf("hold turn: res=%v err=%v", res, err)
		}

		var wg sync.WaitGroup
		statuses := make([]pb.DeliveryStatus, 4)
		for i := range statuses {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				got, gotErr := s.DeliverModelInput(t.Context(), fmt.Sprintf("cmd-busy-%d", idx), &pb.ActorRef{ActorId: "sender"}, &pb.DeliverInputCommand{
					InputId: fmt.Sprintf("busy-%d", idx), Content: "nope", Mode: pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE,
				}, &pb.TurnModelOptions{Model: "model-b"})
				if gotErr != nil {
					t.Errorf("busy %d err: %v", idx, gotErr)
					return
				}
				statuses[idx] = got.GetDeliveryStatus()
			}(i)
		}
		wg.Wait()
		if slices.ContainsFunc(statuses, func(st pb.DeliveryStatus) bool { return st != pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_BUSY }) {
			t.Fatalf("expected all concurrent busy calls rejected busy, got %v", statuses)
		}
		if err := s.Abort(t.Context(), "done"); err != nil {
			t.Fatal(err)
		}
		r.control(pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED, "turn-1")
	})
}

func TestCodexActiveTurnModelLockedAndCustomProvider(t *testing.T) {
	s := newSession(spi.OpenRequest{Spec: &pb.RunSpec{Model: "model-a"}})
	s.mu.Lock()
	s.customProvider = "myprov"
	s.modelExplicit = true
	s.lastTurnID = "turn-1"
	turn := s.reserveLocked()
	turn.model = "model-b"
	if got := s.activeTurnModelLocked("turn-1"); got != "model-a" {
		s.mu.Unlock()
		t.Fatalf("late usage from previous turn attributed to %q, want model-a", got)
	}
	if got := s.activeTurnModelLocked("turn-2"); got != "model-b" {
		s.mu.Unlock()
		t.Fatalf("active usage attributed to %q, want model-b", got)
	}
	// Prefix stripped only for configured custom provider.
	resolved, err := s.resolveTurnModelOptionsLocked(turnOptions{model: "myprov/model-c"})
	if err != nil || resolved.model != "model-c" {
		s.mu.Unlock()
		t.Fatalf("custom provider strip: %+v, %v", resolved, err)
	}
	if _, err := s.resolveTurnModelOptionsLocked(turnOptions{model: "myprov/"}); err == nil {
		s.mu.Unlock()
		t.Fatal("empty model after stripping provider prefix should fail")
	}
	s.mu.Unlock()
}
