package acp

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	acpsdk "github.com/coder/acp-go-sdk"
)

const dshModelFakeEnv = "AGENTD_TEST_DSH_MODEL_FAKE"

func TestDSHModelSwitchFakeAgent(t *testing.T) {
	scenario := os.Getenv(dshModelFakeEnv)
	if scenario == "" {
		return
	}
	if scenario == "legacy-model" || scenario == "legacy-model-fail-after-switch" {
		runLegacySwitchFakeAgent(scenario)
		os.Exit(0)
	}
	agent := &dshModelFakeAgent{
		scenario: scenario,
		model:    "default",
		effort:   "low",
	}
	agent.conn = acpsdk.NewAgentSideConnection(agent, os.Stdout, os.Stdin)
	<-agent.conn.Done()
	os.Exit(0)
}

type dshModelFakeAgent struct {
	acpsdk.Agent
	scenario    string
	conn        *acpsdk.AgentSideConnection
	mu          sync.Mutex
	model       acpsdk.SessionConfigValueId
	effort      acpsdk.SessionConfigValueId
	configCalls []string
	prompts     []string
	hold        chan struct{}
	switched    bool
	timedOut    bool
}

func (a *dshModelFakeAgent) Initialize(context.Context, acpsdk.InitializeRequest) (acpsdk.InitializeResponse, error) {
	return acpsdk.InitializeResponse{ProtocolVersion: acpsdk.ProtocolVersionNumber}, nil
}

func (a *dshModelFakeAgent) NewSession(context.Context, acpsdk.NewSessionRequest) (acpsdk.NewSessionResponse, error) {
	resp := acpsdk.NewSessionResponse{SessionId: "dsh-root"}
	switch a.scenario {
	case "model-no-selectors":
	case "model-only-no-effort":
		resp.ConfigOptions = modelOptions(a.model)
	default:
		resp.ConfigOptions = append(modelOptions(a.model), dshEffortOptions(a.effort)...)
	}
	return resp, nil
}

func (a *dshModelFakeAgent) SetSessionConfigOption(ctx context.Context, req acpsdk.SetSessionConfigOptionRequest) (acpsdk.SetSessionConfigOptionResponse, error) {
	p := req.ValueId
	if p == nil {
		return acpsdk.SetSessionConfigOptionResponse{}, acpsdk.NewInvalidParams("missing valueId")
	}
	a.mu.Lock()
	a.configCalls = append(a.configCalls, string(p.ConfigId)+"="+string(p.Value))
	callNum := len(a.configCalls)
	a.mu.Unlock()

	switch a.scenario {
	case "model-method-missing":
		return acpsdk.SetSessionConfigOptionResponse{}, acpsdk.NewMethodNotFound("session/set_config_option")
	case "notify-during-switch":
		if err := a.conn.SessionUpdate(ctx, acpsdk.SessionNotification{
			SessionId: p.SessionId,
			Update:    acpsdk.UpdateAgentThoughtText("updating-model"),
		}); err != nil {
			return acpsdk.SetSessionConfigOptionResponse{}, err
		}
		time.Sleep(150 * time.Millisecond)
	case "model-mismatch-unchanged":
		return acpsdk.SetSessionConfigOptionResponse{
			ConfigOptions: append(modelOptions("default"), dshEffortOptions("low")...),
		}, nil
	case "model-mismatch-third":
		if p.ConfigId == "agent-model" && p.Value == "requested" {
			a.mu.Lock()
			a.model = "other"
			a.mu.Unlock()
			return acpsdk.SetSessionConfigOptionResponse{
				ConfigOptions: append(modelOptions("other"), dshEffortOptions("low")...),
			}, nil
		}
	case "effort-fails-after-model":
		if p.ConfigId == "reasoning_effort" {
			return acpsdk.SetSessionConfigOptionResponse{}, acpsdk.NewInvalidParams("effort rejected")
		}
	case "effort-missing-after-model":
		if p.ConfigId == "reasoning_effort" {
			return acpsdk.SetSessionConfigOptionResponse{}, acpsdk.NewMethodNotFound("session/set_config_option")
		}
	case "effort-selector-dropped-after-model":
		if p.ConfigId == "agent-model" && p.Value == "requested" {
			a.mu.Lock()
			a.model = p.Value
			a.mu.Unlock()
			return acpsdk.SetSessionConfigOptionResponse{ConfigOptions: modelOptions(p.Value)}, nil
		}
	case "effort-fail-rollback-drifts-effort":
		if p.ConfigId == "reasoning_effort" && p.Value == "high" {
			return acpsdk.SetSessionConfigOptionResponse{}, acpsdk.NewInvalidParams("effort rejected")
		}
		if p.ConfigId == "agent-model" && p.Value == "default" {
			a.mu.Lock()
			a.model = "default"
			a.effort = "medium"
			a.mu.Unlock()
			return acpsdk.SetSessionConfigOptionResponse{
				ConfigOptions: append(modelOptions("default"), dshEffortOptions("medium")...),
			}, nil
		}
	case "effort-fail-rollback-fails":
		if p.ConfigId == "reasoning_effort" {
			return acpsdk.SetSessionConfigOptionResponse{}, acpsdk.NewInvalidParams("effort rejected")
		}
		if p.ConfigId == "agent-model" && p.Value == "default" && callNum >= 2 {
			return acpsdk.SetSessionConfigOptionResponse{}, acpsdk.NewInternalError("rollback failed")
		}
	case "model-timeout-rollback-ok":
		a.mu.Lock()
		first := !a.timedOut
		if first && p.ConfigId == "agent-model" {
			a.timedOut = true
			a.model = p.Value
		}
		a.mu.Unlock()
		if first {
			<-ctx.Done()
			return acpsdk.SetSessionConfigOptionResponse{}, ctx.Err()
		}
	case "model-timeout-rollback-fails":
		a.mu.Lock()
		first := !a.timedOut
		if first && p.ConfigId == "agent-model" {
			a.timedOut = true
			a.model = p.Value
		}
		a.mu.Unlock()
		if first {
			<-ctx.Done()
			return acpsdk.SetSessionConfigOptionResponse{}, ctx.Err()
		}
		return acpsdk.SetSessionConfigOptionResponse{}, acpsdk.NewInternalError("rollback failed")
	}

	a.mu.Lock()
	defer a.mu.Unlock()
	if p.ConfigId == "agent-model" {
		a.model = p.Value
		a.switched = true
		return acpsdk.SetSessionConfigOptionResponse{
			ConfigOptions: append(modelOptions(a.model), dshEffortOptions(a.effort)...),
		}, nil
	}
	if p.ConfigId == "reasoning_effort" {
		a.effort = p.Value
		// Intentionally return only the effort selector to exercise partial-response merging.
		return acpsdk.SetSessionConfigOptionResponse{ConfigOptions: dshEffortOptions(a.effort)}, nil
	}
	return acpsdk.SetSessionConfigOptionResponse{}, acpsdk.NewInvalidParams("unknown config id")
}

func (a *dshModelFakeAgent) Prompt(ctx context.Context, params acpsdk.PromptRequest) (acpsdk.PromptResponse, error) {
	text := params.Prompt[0].Text.Text
	if text == "hold" {
		a.mu.Lock()
		ch := make(chan struct{})
		a.hold = ch
		a.mu.Unlock()
		defer func() {
			a.mu.Lock()
			a.hold = nil
			a.mu.Unlock()
		}()
		_ = a.conn.SessionUpdate(ctx, acpsdk.SessionNotification{
			SessionId: params.SessionId,
			Update:    acpsdk.UpdateAgentMessageText("holding"),
		})
		select {
		case <-ch:
		case <-ctx.Done():
			return acpsdk.PromptResponse{StopReason: acpsdk.StopReasonCancelled}, nil
		}
		return acpsdk.PromptResponse{StopReason: acpsdk.StopReasonEndTurn}, nil
	}
	a.mu.Lock()
	entry := fmt.Sprintf("model=%s;effort=%s;text=%s;calls=%s", a.model, a.effort, text, strings.Join(a.configCalls, ","))
	a.prompts = append(a.prompts, entry)
	a.mu.Unlock()
	_ = a.conn.SessionUpdate(ctx, acpsdk.SessionNotification{
		SessionId: params.SessionId,
		Update:    acpsdk.UpdateAgentMessageText(entry),
	})
	return acpsdk.PromptResponse{StopReason: acpsdk.StopReasonEndTurn}, nil
}

func (a *dshModelFakeAgent) HandleExtensionMethod(_ context.Context, method string, _ json.RawMessage) (any, error) {
	switch method {
	case "_test/state":
		a.mu.Lock()
		defer a.mu.Unlock()
		return map[string]any{
			"model":       string(a.model),
			"effort":      string(a.effort),
			"configCalls": a.configCalls,
			"prompts":     a.prompts,
		}, nil
	case "_test/release":
		a.mu.Lock()
		ch := a.hold
		a.mu.Unlock()
		if ch != nil {
			close(ch)
		}
		return struct{}{}, nil
	default:
		return nil, acpsdk.NewMethodNotFound(method)
	}
}

func runLegacySwitchFakeAgent(scenario string) {
	model := "legacy-a"
	var calls []string
	var prompts []string
	var mu sync.Mutex
	var conn *acpsdk.Connection
	handler := func(_ context.Context, method string, raw json.RawMessage) (any, *acpsdk.RequestError) {
		switch method {
		case acpsdk.AgentMethodInitialize:
			return acpsdk.InitializeResponse{ProtocolVersion: acpsdk.ProtocolVersionNumber}, nil
		case acpsdk.AgentMethodSessionNew:
			return json.RawMessage(`{"sessionId":"legacy-root","models":{"currentModelId":"legacy-a"}}`), nil
		case "session/set_model":
			var req struct {
				ModelID string `json:"modelId"`
			}
			_ = json.Unmarshal(raw, &req)
			mu.Lock()
			calls = append(calls, "legacy="+req.ModelID)
			model = req.ModelID
			mu.Unlock()
			return struct{}{}, nil
		case acpsdk.AgentMethodSessionPrompt:
			var req acpsdk.PromptRequest
			_ = json.Unmarshal(raw, &req)
			mu.Lock()
			entry := fmt.Sprintf("model=%s;text=%s;calls=%s", model, req.Prompt[0].Text.Text, strings.Join(calls, ","))
			prompts = append(prompts, entry)
			mu.Unlock()
			_, _ = acpsdk.SendRequest[json.RawMessage](conn, context.Background(), acpsdk.ClientMethodSessionUpdate, acpsdk.SessionNotification{
				SessionId: "legacy-root",
				Update:    acpsdk.UpdateAgentMessageText(entry),
			})
			return acpsdk.PromptResponse{StopReason: acpsdk.StopReasonEndTurn}, nil
		case "_test/state":
			mu.Lock()
			defer mu.Unlock()
			return map[string]any{"model": model, "configCalls": calls, "prompts": prompts}, nil
		default:
			return nil, acpsdk.NewMethodNotFound(method)
		}
	}
	conn = acpsdk.NewConnection(handler, os.Stdout, os.Stdin)
	<-conn.Done()
}

type fakeAgentState struct {
	Model       string   `json:"model"`
	Effort      string   `json:"effort"`
	ConfigCalls []string `json:"configCalls"`
	Prompts     []string `json:"prompts"`
}

func openDSHModelSession(t *testing.T, id, source, scenario string, spec *agentdv1.RunSpec) (*acpSession, *recordReader) {
	t.Helper()
	t.Setenv(dshModelFakeEnv, scenario)
	d := New(Spec{
		ID: id, Source: source, Executable: os.Args[0], Args: []string{"-test.run=^TestDSHModelSwitchFakeAgent$"},
	})
	if spec == nil {
		spec = &agentdv1.RunSpec{}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	sess, err := d.OpenSession(ctx, spi.OpenRequest{Spec: spec, ResolvedWorkdir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancel()
		sess.Close(ctx, true)
		for range sess.Events() {
		}
		sess.(*acpSession).records.wg.Wait()
	})
	return sess.(*acpSession), &recordReader{t: t, events: sess.Events(), streamID: sess.StreamID()}
}

func readFakeState(t *testing.T, s *acpSession) fakeAgentState {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	raw, err := s.conn.CallExtension(ctx, "_test/state", struct{}{})
	if err != nil {
		t.Fatal(err)
	}
	var st fakeAgentState
	if err := json.Unmarshal(raw, &st); err != nil {
		t.Fatal(err)
	}
	return st
}

func whenIdleCmd(id, content string) *agentdv1.DeliverInputCommand {
	return &agentdv1.DeliverInputCommand{
		InputId: id,
		Content: content,
		Mode:    agentdv1.DeliveryMode_DELIVERY_MODE_WHEN_IDLE,
	}
}

func TestDSHDeliverModelInputPreflightRejections(t *testing.T) {
	t.Run("non-dsh-builtin", func(t *testing.T) {
		s, _ := openDSHModelSession(t, "opencode", "builtin", "switch-ok", nil)
		res, err := s.DeliverModelInput(t.Context(), "c1", nil, whenIdleCmd("i1", "hi"), &agentdv1.TurnModelOptions{Model: "requested"})
		if err != nil || res.GetAccepted() || res.GetDeliveryStatus() != agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED {
			t.Fatalf("got res=%v err=%v", res, err)
		}
		if st := readFakeState(t, s); len(st.ConfigCalls) != 0 || len(st.Prompts) != 0 {
			t.Fatalf("unexpected RPCs: %+v", st)
		}
	})
	t.Run("manifest-dsh-rejected", func(t *testing.T) {
		s, _ := openDSHModelSession(t, "dsh", "manifest", "switch-ok", nil)
		res, err := s.DeliverModelInput(t.Context(), "c1", nil, whenIdleCmd("i1", "hi"), &agentdv1.TurnModelOptions{Model: "requested"})
		if err != nil || res.GetAccepted() || res.GetDeliveryStatus() != agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED {
			t.Fatalf("got res=%v err=%v", res, err)
		}
		if st := readFakeState(t, s); len(st.ConfigCalls) != 0 || len(st.Prompts) != 0 {
			t.Fatalf("unexpected RPCs: %+v", st)
		}
	})
	t.Run("non-when-idle-mode", func(t *testing.T) {
		s, _ := openDSHModelSession(t, "dsh", "builtin", "switch-ok", nil)
		for _, mode := range []agentdv1.DeliveryMode{
			agentdv1.DeliveryMode_DELIVERY_MODE_UNSPECIFIED,
			agentdv1.DeliveryMode_DELIVERY_MODE_NOW,
			agentdv1.DeliveryMode_DELIVERY_MODE_AFTER_TURN,
			agentdv1.DeliveryMode_DELIVERY_MODE_INTERRUPT,
		} {
			res, err := s.DeliverModelInput(t.Context(), "c1", nil, &agentdv1.DeliverInputCommand{InputId: "i1", Content: "hi", Mode: mode}, &agentdv1.TurnModelOptions{Model: "requested"})
			if err != nil || res.GetAccepted() || res.GetDeliveryStatus() != agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED {
				t.Fatalf("mode %v: got res=%v err=%v", mode, res, err)
			}
		}
		if st := readFakeState(t, s); len(st.ConfigCalls) != 0 || len(st.Prompts) != 0 {
			t.Fatalf("unexpected RPCs: %+v", st)
		}
	})
	t.Run("service-tier-unsupported", func(t *testing.T) {
		s, _ := openDSHModelSession(t, "dsh", "builtin", "switch-ok", nil)
		res, err := s.DeliverModelInput(t.Context(), "c1", nil, whenIdleCmd("i1", "hi"), &agentdv1.TurnModelOptions{Model: "requested", ServiceTier: "priority"})
		if err != nil || res.GetAccepted() || res.GetDeliveryStatus() != agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED {
			t.Fatalf("got res=%v err=%v", res, err)
		}
		if st := readFakeState(t, s); len(st.ConfigCalls) != 0 || len(st.Prompts) != 0 {
			t.Fatalf("unexpected RPCs: %+v", st)
		}
	})
	t.Run("invalid-input-part", func(t *testing.T) {
		s, _ := openDSHModelSession(t, "dsh", "builtin", "switch-ok", nil)
		cmd := whenIdleCmd("i1", "hi")
		cmd.Parts = []*agentdv1.InputPart{{Kind: "image", DataBase64: "AAAA"}}
		res, err := s.DeliverModelInput(t.Context(), "c1", nil, cmd, &agentdv1.TurnModelOptions{Model: "requested"})
		if err != nil || res.GetAccepted() || res.GetDeliveryStatus() != agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED {
			t.Fatalf("got res=%v err=%v", res, err)
		}
		if st := readFakeState(t, s); len(st.ConfigCalls) != 0 || len(st.Prompts) != 0 {
			t.Fatalf("unexpected RPCs: %+v", st)
		}
	})
	t.Run("no-model-selector", func(t *testing.T) {
		s, _ := openDSHModelSession(t, "dsh", "builtin", "model-no-selectors", nil)
		res, err := s.DeliverModelInput(t.Context(), "c1", nil, whenIdleCmd("i1", "hi"), &agentdv1.TurnModelOptions{Model: "requested"})
		if err != nil || res.GetAccepted() || res.GetDeliveryStatus() != agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED {
			t.Fatalf("got res=%v err=%v", res, err)
		}
		if st := readFakeState(t, s); len(st.ConfigCalls) != 0 || len(st.Prompts) != 0 {
			t.Fatalf("unexpected RPCs: %+v", st)
		}
	})
	t.Run("no-effort-selector-when-model-unchanged", func(t *testing.T) {
		s, _ := openDSHModelSession(t, "dsh", "builtin", "model-only-no-effort", nil)
		res, err := s.DeliverModelInput(t.Context(), "c1", nil, whenIdleCmd("i1", "hi"), &agentdv1.TurnModelOptions{Model: "default", ReasoningEffort: "high"})
		if err != nil || res.GetAccepted() || res.GetDeliveryStatus() != agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED {
			t.Fatalf("got res=%v err=%v", res, err)
		}
		if st := readFakeState(t, s); len(st.ConfigCalls) != 0 || len(st.Prompts) != 0 {
			t.Fatalf("unexpected RPCs: %+v", st)
		}
	})
	t.Run("method-not-found-on-first-call", func(t *testing.T) {
		s, _ := openDSHModelSession(t, "dsh", "builtin", "model-method-missing", nil)
		res, err := s.DeliverModelInput(t.Context(), "c1", nil, whenIdleCmd("i1", "hi"), &agentdv1.TurnModelOptions{Model: "requested"})
		if err != nil || res.GetAccepted() || res.GetDeliveryStatus() != agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED {
			t.Fatalf("got res=%v err=%v", res, err)
		}
		if st := readFakeState(t, s); len(st.Prompts) != 0 {
			t.Fatalf("prompt should not have been sent: %+v", st)
		}
	})
	t.Run("busy-session", func(t *testing.T) {
		s, records := openDSHModelSession(t, "dsh", "builtin", "switch-ok", nil)
		if _, err := s.Deliver(t.Context(), "c0", nil, whenIdleCmd("i0", "hold")); err != nil {
			t.Fatal(err)
		}
		records.text("holding")
		res, err := s.DeliverModelInput(t.Context(), "c1", nil, whenIdleCmd("i1", "hi"), &agentdv1.TurnModelOptions{Model: "requested"})
		if err != nil || res.GetAccepted() || res.GetDeliveryStatus() != agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_BUSY {
			t.Fatalf("got res=%v err=%v", res, err)
		}
		if _, err := s.conn.CallExtension(t.Context(), "_test/release", struct{}{}); err != nil {
			t.Fatal(err)
		}
		records.control(turnEnded)
	})
}

func TestDSHDeliverModelInputSuccessAndPersistence(t *testing.T) {
	s, records := openDSHModelSession(t, "dsh", "builtin", "switch-ok", nil)
	res, err := s.DeliverModelInput(t.Context(), "c1", nil, whenIdleCmd("i1", "first"), &agentdv1.TurnModelOptions{
		Model: "requested", ReasoningEffort: "high",
	})
	if err != nil || !res.GetAccepted() || res.GetDeliveryStatus() != agentdv1.DeliveryStatus_DELIVERY_STATUS_STARTED {
		t.Fatalf("got res=%v err=%v", res, err)
	}
	if res.GetEffectiveReasoningEffort() != "high" {
		t.Fatalf("effective effort = %q, want high", res.GetEffectiveReasoningEffort())
	}
	records.text("model=requested;effort=high;text=first;calls=agent-model=requested,reasoning_effort=high")
	records.control(turnEnded)

	// Follow-up normal Deliver keeps the switched model and effort with no extra RPC.
	res2, err := s.Deliver(t.Context(), "c2", nil, whenIdleCmd("i2", "second"))
	if err != nil || !res2.GetAccepted() || res2.GetDeliveryStatus() != agentdv1.DeliveryStatus_DELIVERY_STATUS_STARTED {
		t.Fatalf("follow-up got res=%v err=%v", res2, err)
	}
	records.text("model=requested;effort=high;text=second;calls=agent-model=requested,reasoning_effort=high")
	records.control(turnEnded)

	// No-op DeliverModelInput sends zero extra config RPCs.
	res3, err := s.DeliverModelInput(t.Context(), "c3", nil, whenIdleCmd("i3", "third"), &agentdv1.TurnModelOptions{
		Model: "requested", ReasoningEffort: "high",
	})
	if err != nil || !res3.GetAccepted() || res3.GetDeliveryStatus() != agentdv1.DeliveryStatus_DELIVERY_STATUS_STARTED {
		t.Fatalf("no-op got res=%v err=%v", res3, err)
	}
	records.text("model=requested;effort=high;text=third;calls=agent-model=requested,reasoning_effort=high")
	records.control(turnEnded)

	// Switching back verifies the model selector was preserved across the partial effort response.
	res4, err := s.DeliverModelInput(t.Context(), "c4", nil, whenIdleCmd("i4", "fourth"), &agentdv1.TurnModelOptions{
		Model: "default",
	})
	if err != nil || !res4.GetAccepted() {
		t.Fatalf("switch back got res=%v err=%v", res4, err)
	}
	records.text("model=default;effort=high;text=fourth;calls=agent-model=requested,reasoning_effort=high,agent-model=default")
	records.control(turnEnded)
}

func TestDSHDeliverModelInputPartialFailuresAndRollback(t *testing.T) {
	cases := []struct {
		name      string
		scenario  string
		wantCalls string
	}{
		{"effort-rejected-after-model", "effort-fails-after-model", "agent-model=requested,reasoning_effort=high,agent-model=default"},
		{"effort-method-missing-after-model", "effort-missing-after-model", "agent-model=requested,reasoning_effort=high,agent-model=default"},
		{"effort-selector-dropped-after-model", "effort-selector-dropped-after-model", "agent-model=requested,agent-model=default"},
		{"effort-rollback-after-drift", "effort-fail-rollback-drifts-effort", "agent-model=requested,reasoning_effort=high,agent-model=default,reasoning_effort=low"},
		{"model-mismatch-unchanged", "model-mismatch-unchanged", "agent-model=requested"},
		{"model-mismatch-third", "model-mismatch-third", "agent-model=requested,agent-model=default"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s, records := openDSHModelSession(t, "dsh", "builtin", tc.scenario, nil)
			res, err := s.DeliverModelInput(t.Context(), "c1", nil, whenIdleCmd("i1", "never-sent"), &agentdv1.TurnModelOptions{
				Model: "requested", ReasoningEffort: "high",
			})
			if err != nil {
				t.Fatal(err)
			}
			if res.GetAccepted() || res.GetDeliveryStatus() != agentdv1.DeliveryStatus_DELIVERY_STATUS_FAILED {
				t.Fatalf("partial/native failure must return FAILED, got %v", res)
			}
			st := readFakeState(t, s)
			if st.Model != "default" || st.Effort != "low" || len(st.Prompts) != 0 || strings.Join(st.ConfigCalls, ",") != tc.wantCalls {
				t.Fatalf("state = %+v, want model=default effort=low prompts=0 calls=%s", st, tc.wantCalls)
			}
			// Because rollback succeeded cleanly, follow-up normal Deliver continues safely.
			res2, err := s.Deliver(t.Context(), "c2", nil, whenIdleCmd("i2", "after"))
			if err != nil || !res2.GetAccepted() {
				t.Fatalf("follow-up after clean rollback failed: res=%v err=%v", res2, err)
			}
			records.text("model=default;effort=low;text=after;calls=" + tc.wantCalls)
			records.control(turnEnded)
		})
	}
}

func TestDSHDeliverModelInputPoisonedWhenRollbackFails(t *testing.T) {
	s, _ := openDSHModelSession(t, "dsh", "builtin", "effort-fail-rollback-fails", nil)
	res, err := s.DeliverModelInput(t.Context(), "c1", nil, whenIdleCmd("i1", "never-sent"), &agentdv1.TurnModelOptions{
		Model: "requested", ReasoningEffort: "high",
	})
	if err != nil || res.GetAccepted() || res.GetDeliveryStatus() != agentdv1.DeliveryStatus_DELIVERY_STATUS_FAILED {
		t.Fatalf("got res=%v err=%v", res, err)
	}
	if s.ParkForReuse() {
		t.Fatal("poisoned session must not park for reuse")
	}
	for _, mode := range []agentdv1.DeliveryMode{
		agentdv1.DeliveryMode_DELIVERY_MODE_WHEN_IDLE,
		agentdv1.DeliveryMode_DELIVERY_MODE_AFTER_TURN,
		agentdv1.DeliveryMode_DELIVERY_MODE_INTERRUPT,
		agentdv1.DeliveryMode_DELIVERY_MODE_NOW,
	} {
		follow, err := s.Deliver(t.Context(), "c2", nil, &agentdv1.DeliverInputCommand{InputId: "i2", Content: "blocked", Mode: mode})
		if err != nil || follow.GetAccepted() || follow.GetDeliveryStatus() != agentdv1.DeliveryStatus_DELIVERY_STATUS_FAILED {
			t.Fatalf("mode %v after failed rollback: got res=%v err=%v", mode, follow, err)
		}
	}
	again, err := s.DeliverModelInput(t.Context(), "c3", nil, whenIdleCmd("i3", "blocked"), &agentdv1.TurnModelOptions{Model: "default"})
	if err != nil || again.GetAccepted() || again.GetDeliveryStatus() != agentdv1.DeliveryStatus_DELIVERY_STATUS_FAILED {
		t.Fatalf("DeliverModelInput after failed rollback: got res=%v err=%v", again, err)
	}
	if st := readFakeState(t, s); len(st.Prompts) != 0 {
		t.Fatalf("no prompt should run on poisoned session: %+v", st)
	}
}

func TestDSHDeliverModelInputTimeoutRollbackAndPoison(t *testing.T) {
	t.Run("timeout-rollback-succeeds", func(t *testing.T) {
		s, records := openDSHModelSession(t, "dsh", "builtin", "model-timeout-rollback-ok", nil)
		ctx, cancel := context.WithTimeout(t.Context(), 120*time.Millisecond)
		defer cancel()
		res, err := s.DeliverModelInput(ctx, "c1", nil, whenIdleCmd("i1", "never-sent"), &agentdv1.TurnModelOptions{Model: "requested"})
		if err != nil || res.GetAccepted() || res.GetDeliveryStatus() != agentdv1.DeliveryStatus_DELIVERY_STATUS_FAILED {
			t.Fatalf("got res=%v err=%v", res, err)
		}
		if res.GetFailure().GetCode() != agentdv1.FailureCode_FAILURE_CODE_TIMEOUT {
			t.Fatalf("failure code = %v, want TIMEOUT", res.GetFailure().GetCode())
		}
		st := readFakeState(t, s)
		if st.Model != "default" || len(st.Prompts) != 0 || strings.Join(st.ConfigCalls, ",") != "agent-model=requested,agent-model=default" {
			t.Fatalf("unexpected state after timeout rollback: %+v", st)
		}
		res2, err := s.Deliver(t.Context(), "c2", nil, whenIdleCmd("i2", "after"))
		if err != nil || !res2.GetAccepted() {
			t.Fatalf("follow-up after timeout rollback failed: %v %v", res2, err)
		}
		records.text("model=default;effort=low;text=after;calls=agent-model=requested,agent-model=default")
		records.control(turnEnded)
	})
	t.Run("timeout-rollback-fails-poisons", func(t *testing.T) {
		s, _ := openDSHModelSession(t, "dsh", "builtin", "model-timeout-rollback-fails", nil)
		ctx, cancel := context.WithTimeout(t.Context(), 120*time.Millisecond)
		defer cancel()
		res, err := s.DeliverModelInput(ctx, "c1", nil, whenIdleCmd("i1", "never-sent"), &agentdv1.TurnModelOptions{Model: "requested"})
		if err != nil || res.GetAccepted() || res.GetDeliveryStatus() != agentdv1.DeliveryStatus_DELIVERY_STATUS_FAILED {
			t.Fatalf("got res=%v err=%v", res, err)
		}
		follow, err := s.Deliver(t.Context(), "c2", nil, whenIdleCmd("i2", "blocked"))
		if err != nil || follow.GetAccepted() || follow.GetDeliveryStatus() != agentdv1.DeliveryStatus_DELIVERY_STATUS_FAILED {
			t.Fatalf("follow-up should be blocked after failed rollback: %v %v", follow, err)
		}
	})
}

func TestDSHDeliverModelInputNotificationConcurrency(t *testing.T) {
	s, records := openDSHModelSession(t, "dsh", "builtin", "notify-during-switch", nil)
	done := make(chan *agentdv1.CommandResult, 1)
	go func() {
		res, err := s.DeliverModelInput(t.Context(), "c1", nil, whenIdleCmd("i1", "after-notify"), &agentdv1.TurnModelOptions{Model: "requested"})
		if err != nil {
			t.Errorf("DeliverModelInput error: %v", err)
		}
		done <- res
	}()
	// Wait until the fake agent's notification arrives while SetSessionConfigOption is in flight.
	records.waitFor(func(env *agentdv1.RecordEnvelope) bool {
		return env.GetSemanticEvent().GetKind() == agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_REASONING_DELTA &&
			env.GetSemanticEvent().GetText() == "updating-model"
	})
	busy, err := s.Deliver(t.Context(), "c2", nil, whenIdleCmd("i2", "concurrent"))
	if err != nil || busy.GetAccepted() || busy.GetDeliveryStatus() != agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_BUSY {
		t.Fatalf("concurrent WHEN_IDLE got res=%v err=%v", busy, err)
	}
	res := <-done
	if !res.GetAccepted() || res.GetDeliveryStatus() != agentdv1.DeliveryStatus_DELIVERY_STATUS_STARTED {
		t.Fatalf("switch got %v", res)
	}
	records.text("model=requested;effort=low;text=after-notify;calls=agent-model=requested")
	records.control(turnEnded)
}

func TestDSHDeliverModelInputLegacyModel(t *testing.T) {
	s, records := openDSHModelSession(t, "dsh", "builtin", "legacy-model", nil)
	// Legacy session without effort selector rejects effort request before making any RPC.
	bad, err := s.DeliverModelInput(t.Context(), "c0", nil, whenIdleCmd("i0", "no"), &agentdv1.TurnModelOptions{
		Model: "legacy-b", ReasoningEffort: "high",
	})
	if err != nil || bad.GetAccepted() || bad.GetDeliveryStatus() != agentdv1.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED {
		t.Fatalf("got res=%v err=%v", bad, err)
	}
	if st := readFakeState(t, s); len(st.ConfigCalls) != 0 {
		t.Fatalf("unexpected RPCs: %+v", st)
	}
	res, err := s.DeliverModelInput(t.Context(), "c1", nil, whenIdleCmd("i1", "first"), &agentdv1.TurnModelOptions{Model: "legacy-b"})
	if err != nil || !res.GetAccepted() || res.GetDeliveryStatus() != agentdv1.DeliveryStatus_DELIVERY_STATUS_STARTED {
		t.Fatalf("got res=%v err=%v", res, err)
	}
	records.text("model=legacy-b;text=first;calls=legacy=legacy-b")
	records.control(turnEnded)

	res2, err := s.Deliver(t.Context(), "c2", nil, whenIdleCmd("i2", "second"))
	if err != nil || !res2.GetAccepted() {
		t.Fatalf("follow-up got res=%v err=%v", res2, err)
	}
	records.text("model=legacy-b;text=second;calls=legacy=legacy-b")
	records.control(turnEnded)
}
