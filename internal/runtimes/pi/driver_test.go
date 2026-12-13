package pi

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func fakeDriver(t *testing.T, scenario string) *Driver {
	t.Helper()
	t.Setenv("GORACE", "atexit_sleep_ms=0")
	driver := New(os.Args[0])
	driver.prefixArgs = []string{"-test.run=^TestPiHelperProcess$", "--", "fake-pi", scenario}
	return driver
}

func TestPiRejectsForkWithoutProfile(t *testing.T) {
	d := New("missing-pi-fixture")
	session, err := d.OpenSession(t.Context(), spi.OpenRequest{Spec: &pb.RunSpec{
		ForkSession: true, NativeSessionHandle: "source",
	}})
	if session != nil || err == nil || !strings.Contains(err.Error(), "UNSUPPORTED_OPTION") ||
		!strings.Contains(err.Error(), "Pi fork_session requires a source handle") {
		t.Fatalf("session %v, error %v", session, err)
	}
	caps := capabilities()
	if !caps.GetSupportsFork() || !caps.GetSupportsImageInput() {
		t.Fatalf("unexpected capabilities: %v", caps)
	}
}

func TestProbe(t *testing.T) {
	t.Setenv("PI_CODING_AGENT_DIR", t.TempDir())
	d := fakeDriver(t, "probe")
	for _, level := range []pb.ProbeLevel{pb.ProbeLevel_PROBE_LEVEL_LOCAL, pb.ProbeLevel_PROBE_LEVEL_ACCOUNT, pb.ProbeLevel_PROBE_LEVEL_MODELS} {
		t.Run(level.String(), func(t *testing.T) {
			desc, err := d.Probe(t.Context(), level)
			if err != nil || !desc.GetInstalled() || desc.GetVersion() != "0.84.1" ||
				desc.GetProtocolFamily() != pb.ProtocolFamily_PROTOCOL_FAMILY_PI {
				t.Fatalf("probe = %v, %v", desc, err)
			}
			want := pb.RuntimeAuthState_RUNTIME_AUTH_STATE_NOT_PROBED
			if level != pb.ProbeLevel_PROBE_LEVEL_LOCAL {
				want = pb.RuntimeAuthState_RUNTIME_AUTH_STATE_AUTHENTICATED
			}
			if desc.GetAuthenticated() != (level != pb.ProbeLevel_PROBE_LEVEL_LOCAL) ||
				desc.GetAuthState() != want || !desc.GetProbedAt().IsValid() || desc.GetProbeError() != "" {
				t.Fatalf("unexpected account readiness: %v", desc)
			}
			wantCatalog := pb.ModelCatalogState_MODEL_CATALOG_STATE_NOT_PROBED
			if level == pb.ProbeLevel_PROBE_LEVEL_MODELS {
				wantCatalog = pb.ModelCatalogState_MODEL_CATALOG_STATE_AVAILABLE
			}
			if desc.GetModelCatalogState() != wantCatalog || desc.GetModelCatalogIssue() != pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_UNSPECIFIED {
				t.Fatalf("model catalog = %v", desc)
			}
			if level == pb.ProbeLevel_PROBE_LEVEL_MODELS {
				models := desc.GetModels()
				if len(models) != 1 || models[0].GetId() != "local/test-model" ||
					models[0].GetDisplayName() != "Test Model" || models[0].GetContextWindow() != 64000 ||
					!models[0].GetIsDefault() || desc.GetDefaultModel() != "local/test-model" {
					t.Fatalf("models = %v", models)
				}
			} else if len(desc.GetModels()) != 0 {
				t.Fatalf("probe unexpectedly populated models: %v", desc)
			}
			caps := desc.GetCapabilities()
			if !caps.GetSupportsResume() || !caps.GetSupportsSteer() || !caps.GetSupportsCompact() ||
				caps.GetSupportsWithdraw() || caps.GetDurableNativeQueue() || !caps.GetSupportsUserQuestions() ||
				!caps.GetSupportsMcpHttp() || !caps.GetSupportsMcpStdio() ||
				caps.GetAttributionTier() != pb.AttributionTier_ATTRIBUTION_TIER_OPAQUE {
				t.Fatalf("unexpected capabilities: %v", caps)
			}
		})
	}
}

func TestProbeDegradesGracefully(t *testing.T) {
	t.Setenv("PI_CODING_AGENT_DIR", t.TempDir())
	for _, scenario := range []string{"unauthenticated", "probe-error", "probe-timeout"} {
		t.Run(scenario, func(t *testing.T) {
			d := fakeDriver(t, scenario)
			desc, err := d.Probe(t.Context(), pb.ProbeLevel_PROBE_LEVEL_ACCOUNT)
			if err != nil || !desc.GetInstalled() || desc.GetAuthenticated() {
				t.Fatalf("probe = %v, %v", desc, err)
			}
			want := pb.RuntimeAuthState_RUNTIME_AUTH_STATE_PROBE_FAILED
			if scenario == "unauthenticated" {
				want = pb.RuntimeAuthState_RUNTIME_AUTH_STATE_UNAUTHENTICATED
			}
			if desc.GetAuthState() != want || !desc.GetProbedAt().IsValid() ||
				(desc.GetProbeError() != "") != (want == pb.RuntimeAuthState_RUNTIME_AUTH_STATE_PROBE_FAILED) ||
				strings.Contains(desc.GetProbeError(), "raw-secret") {
				t.Fatalf("unexpected readiness %v", desc)
			}
		})
	}
}

func openFake(t *testing.T, scenario string, spec *pb.RunSpec) spi.RuntimeSession {
	return openFakeAt(t, scenario, spec, t.TempDir(), "")
}

func openFakeAt(t *testing.T, scenario string, spec *pb.RunSpec, workdir, store string) spi.RuntimeSession {
	t.Helper()
	d := fakeDriver(t, scenario)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	s, err := d.OpenSession(ctx, spi.OpenRequest{Spec: spec, ResolvedWorkdir: workdir, SessionStoreDir: store})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close(context.Background(), true) })
	return s
}

const opaque = `{ "type": "unrecognized", "value": [1,{"new":"field"}]  }`

func TestSessionLifecycle(t *testing.T) {
	for _, scenario := range []string{"lifecycle", "legacy"} {
		t.Run(scenario, func(t *testing.T) {
			workdir, store := t.TempDir(), t.TempDir()
			handle := filepath.Join(store, "pi", "existing.jsonl")
			writeSessionFixture(t, handle, workdir, "")
			t.Setenv("AGENTD_TEST_PI_SESSION", handle)
			s := openFakeAt(t, scenario, &pb.RunSpec{
				RunId: "run", SessionId: "session", InputId: "initial-id", Prompt: "Hello", Model: "local/test-model",
				SystemInstructions: "-Keep it short", NativeSessionHandle: handle, ReasoningEffort: "high",
				Sender: &pb.ActorRef{ActorId: "user"},
				InputParts: []*pb.InputPart{
					{Kind: "text", Text: "Details"},
					{Kind: "file_ref", Path: "main.go", StartLine: 12, EndLine: 15, Label: "source"},
					{Kind: "image", MimeType: "image/png", DataBase64: "aW1hZ2U="},
				},
			}, workdir, store)
			if got := s.NativeSessionHandle(); got != handle {
				t.Fatalf("resume handle = %q", got)
			}
			var native, projected []string
			var last *pb.RecordEnvelope
			var seq uint64
			var closed bool
			for record := range drain(t, s.Events()) {
				seq++
				if record.GetSeq() != seq || record.GetRunId() != "run" || record.GetSessionId() != "session" ||
					record.GetStreamId() != s.StreamID() || record.GetObservedAt() == nil || record.GetNativeSessionId() != "pi-id" {
					t.Fatalf("malformed envelope: %v", record)
				}
				switch {
				case record.GetNativeFrame() != nil:
					f := record.GetNativeFrame()
					if f.GetProtocolFamily() != pb.ProtocolFamily_PROTOCOL_FAMILY_PI ||
						f.GetDirection() != pb.FrameDirection_FRAME_DIRECTION_INBOUND || !json.Valid([]byte(f.GetRawJson())) {
						t.Fatalf("malformed native frame: %v", f)
					}
					if f.GetFrameType() == "unrecognized" && f.GetRawJson() != opaque {
						t.Fatalf("native frame changed: %s", f.GetRawJson())
					}
					native = append(native, f.GetFrameType())
				case record.GetControlEvent() != nil:
					ev := record.GetControlEvent()
					projected = append(projected, ev.GetKind().String())
					if ev.GetKind() == pb.ControlEventKind_CONTROL_EVENT_KIND_USAGE_REPORTED &&
						(ev.GetUsage().GetInputTokens() != 13 || ev.GetUsage().GetOutputTokens() != 3 || ev.GetUsage().GetCacheReadTokens() != 2) {
						t.Fatalf("incorrect usage: %v", ev)
					}
					if ev.GetKind() == pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED {
						closed = s.Close(t.Context(), false) == pb.CleanupState_CLEANUP_STATE_CONFIRMED
					}
				case record.GetSemanticEvent() != nil:
					ev := record.GetSemanticEvent()
					projected = append(projected, ev.GetKind().String())
					if ev.GetKind() == pb.SemanticEventKind_SEMANTIC_EVENT_KIND_USER_INPUT &&
						(ev.GetAttributes()["input_id"] != "initial-id" || ev.GetText() != "Hello" || ev.GetSender().GetActorId() != "user") {
						t.Fatalf("incorrect input projection: %v", ev)
					}
				}
				last = record
			}
			if !closed {
				t.Fatal("Pi did not close cleanly after the turn")
			}
			assertTerminal(t, last, pb.RunState_RUN_STATE_SUCCEEDED)
			requireSequence(t, native, "response", "response", "agent_start", "turn_start", "message_update",
				"message_update", "tool_execution_start", "tool_execution_end", "message_end", "turn_end", "unrecognized", "agent_end")
			if scenario != "legacy" {
				requireSequence(t, native, "agent_end", "auto_compaction_end", "agent_settled")
			}
			requireSequence(t, projected, "CONTROL_EVENT_KIND_SESSION_OPENED", "SEMANTIC_EVENT_KIND_USER_INPUT",
				"CONTROL_EVENT_KIND_TURN_STARTED", "SEMANTIC_EVENT_KIND_REASONING_DELTA", "SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA",
				"SEMANTIC_EVENT_KIND_TOOL_CALL_STARTED", "SEMANTIC_EVENT_KIND_TOOL_CALL_COMPLETED", "CONTROL_EVENT_KIND_USAGE_REPORTED",
				"CONTROL_EVENT_KIND_TURN_ENDED", "CONTROL_EVENT_KIND_RUN_TERMINAL")
		})
	}
}

func TestDeliverModes(t *testing.T) {
	const (
		now       = pb.DeliveryMode_DELIVERY_MODE_NOW
		afterTurn = pb.DeliveryMode_DELIVERY_MODE_AFTER_TURN
		whenIdle  = pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE
		interrupt = pb.DeliveryMode_DELIVERY_MODE_INTERRUPT
	)
	for _, tc := range []struct {
		name, method string
		busy         bool
		mode         pb.DeliveryMode
		want         pb.DeliveryStatus
	}{
		{"now active", "steer", true, now, pb.DeliveryStatus_DELIVERY_STATUS_INJECTED},
		{"now idle", "", false, now, pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_NO_ACTIVE_TURN},
		{"after active", "follow_up", true, afterTurn, pb.DeliveryStatus_DELIVERY_STATUS_QUEUED_NATIVE},
		{"after idle", "prompt", false, afterTurn, pb.DeliveryStatus_DELIVERY_STATUS_STARTED},
		{"when active", "", true, whenIdle, pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_BUSY},
		{"when idle", "prompt", false, whenIdle, pb.DeliveryStatus_DELIVERY_STATUS_STARTED},
		{"interrupt active", "prompt", true, interrupt, pb.DeliveryStatus_DELIVERY_STATUS_INTERRUPTED_AND_STARTED},
		{"interrupt idle", "prompt", false, interrupt, pb.DeliveryStatus_DELIVERY_STATUS_INTERRUPTED_AND_STARTED},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spec := &pb.RunSpec{}
			if tc.busy {
				spec.Prompt = "hold"
			}
			s := openFake(t, "delivery", spec)
			result, err := s.Deliver(t.Context(), "delivery-id", nil, &pb.DeliverInputCommand{
				Content: "delivery", Mode: tc.mode, InputId: "input-delivery",
			})
			if err != nil || result.GetAccepted() != (tc.method != "") || result.GetDeliveryStatus() != tc.want {
				t.Fatalf("deliver = %v, %v", result, err)
			}
			if !result.GetAccepted() {
				return
			}
			s.Close(context.Background(), false)
			var replies []string
			for record := range drain(t, s.Events()) {
				var reply frame
				f := record.GetNativeFrame()
				if f.GetFrameType() == "response" && json.Unmarshal([]byte(f.GetRawJson()), &reply) == nil {
					if reply.ID == "delivery-id" || reply.Command == "abort" {
						replies = append(replies, reply.Command)
					}
				}
				if f.GetFrameType() == "agent_settled" {
					replies = append(replies, f.GetFrameType())
				}
			}
			want := []string{tc.method}
			if tc.mode == interrupt {
				want = []string{"abort", tc.method}
				if tc.busy {
					want = []string{"abort", "agent_settled", tc.method}
				}
			}
			if !reflect.DeepEqual(replies, want) {
				t.Fatalf("RPC replies = %v, want %v", replies, want)
			}
		})
	}
}

func TestCompactAndUnsupportedInteractions(t *testing.T) {
	s := openFake(t, "delivery", &pb.RunSpec{})
	compacting := s.(spi.CompactingSession)
	result, err := compacting.Compact(t.Context(), "compact-accepted", "retain decisions")
	if err != nil || !result.GetAccepted() || result.GetCommandId() != "compact-accepted" {
		t.Fatalf("compact = %v, %v", result, err)
	}
	result, err = compacting.Compact(t.Context(), "compact-rejected", "reject")
	if err == nil || !strings.Contains(err.Error(), "too short") || result.GetAccepted() {
		t.Fatalf("rejected compact = %v, %v", result, err)
	}
	if err := s.Withdraw(t.Context(), "queued"); err == nil || !strings.Contains(err.Error(), "UNSUPPORTED_OPTION") {
		t.Fatalf("withdraw = %v", err)
	}
	if err := s.AnswerInteraction(t.Context(), &pb.AnswerInteractionCommand{}); err == nil || !strings.Contains(err.Error(), "no longer pending") {
		t.Fatalf("answer interaction = %v", err)
	}
}

func TestUnsupportedOptionsBeforeSpawn(t *testing.T) {
	d := New(filepath.Join(t.TempDir(), "nonexistent"))
	for _, tc := range []struct {
		spec *pb.RunSpec
		want string
	}{
		{&pb.RunSpec{McpServers: []*pb.McpServerSpec{{Name: "test"}}}, "MCP"},
		{&pb.RunSpec{UserQuestionsMode: "invalid"}, "user_questions_mode"},
		{&pb.RunSpec{UserConfigurationMode: "invalid"}, "user_configuration_mode"},
		{&pb.RunSpec{UserConfigurationMode: "include", ApprovalMode: "ask"}, "arbitrary extensions"},
	} {
		s, err := d.OpenSession(t.Context(), spi.OpenRequest{Spec: tc.spec})
		if s != nil || err == nil || !strings.Contains(err.Error(), tc.want) || !strings.Contains(err.Error(), "UNSUPPORTED_OPTION") {
			t.Fatalf("open = %v, %v", s, err)
		}
	}
}

func TestAbortAndCrash(t *testing.T) {
	for _, tc := range []struct {
		scenario string
		state    pb.RunState
	}{
		{"delivery", pb.RunState_RUN_STATE_CANCELLED},
		{"crash", pb.RunState_RUN_STATE_FAILED},
		{"extension", pb.RunState_RUN_STATE_SUCCEEDED},
	} {
		t.Run(tc.scenario, func(t *testing.T) {
			s := openFake(t, tc.scenario, &pb.RunSpec{Prompt: "hold"})
			if tc.scenario == "delivery" {
				if err := s.Abort(t.Context(), "stop"); err != nil {
					t.Fatal(err)
				}
			}
			var last *pb.RecordEnvelope
			for rec := range drain(t, s.Events()) {
				last = rec
				if rec.GetNativeFrame().GetFrameType() == "agent_settled" {
					s.Close(t.Context(), false)
				}
			}
			assertTerminal(t, last, tc.state)
		})
	}
}

func TestPiKeepsSessionOpenAcrossTurns(t *testing.T) {
	for _, scenario := range []string{"legacy", "multi-turn"} {
		t.Run(scenario, func(t *testing.T) {
			if scenario == "legacy" {
				scenario = "multi-turn-legacy"
			}
			s := openFake(t, scenario, &pb.RunSpec{Prompt: "first"})
			first := waitPiTurnEnd(t, s)
			result, err := s.Deliver(t.Context(), "next", nil, &pb.DeliverInputCommand{
				Content: "second", Mode: pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE,
			})
			if err != nil || result.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_STARTED {
				t.Fatalf("second turn: %v, %v", result, err)
			}
			second := waitPiTurnEnd(t, s)
			if first.GetTurnId() == "" || second.GetTurnId() == "" || first.GetTurnId() == second.GetTurnId() {
				t.Fatalf("expected distinct turn IDs, got %q and %q", first.GetTurnId(), second.GetTurnId())
			}
			result, err = s.(spi.CompactingSession).Compact(t.Context(), "compact-accepted", "retain decisions")
			if err != nil || !result.GetAccepted() {
				t.Fatalf("compact after second turn: %v, %v", result, err)
			}
			if got := s.Close(t.Context(), false); got != pb.CleanupState_CLEANUP_STATE_CONFIRMED {
				t.Fatalf("Close = %s", got)
			}
			var terminal *pb.RecordEnvelope
			for terminal = range drain(t, s.Events()) {
			}
			assertTerminal(t, terminal, pb.RunState_RUN_STATE_SUCCEEDED)
			if terminal.GetControlEvent().GetUsage().GetInputTokens() != 26 {
				t.Fatalf("expected usage from both turns, got %v", terminal.GetControlEvent().GetUsage())
			}
		})
	}
}

func waitPiTurnEnd(t *testing.T, s spi.RuntimeSession) *pb.RecordEnvelope {
	t.Helper()
	for rec := range drain(t, s.Events()) {
		if rec.GetControlEvent().GetKind() == pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED {
			return rec
		}
	}
	t.Fatal("no Pi turn end")
	return nil
}

func assertTerminal(t *testing.T, last *pb.RecordEnvelope, state pb.RunState) {
	t.Helper()
	terminal := last.GetControlEvent()
	if terminal.GetKind() != pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL ||
		terminal.GetRunState() != state || terminal.GetCleanupState() != pb.CleanupState_CLEANUP_STATE_CONFIRMED {
		t.Fatalf("unexpected terminal record: %v", last)
	}
}

func requireSequence(t *testing.T, got []string, expected ...string) {
	t.Helper()
	for _, ev := range expected {
		i := slices.Index(got, ev)
		if i < 0 {
			t.Fatalf("missing %s in remaining sequence %v", ev, got)
		}
		got = got[i+1:]
	}
}

func drain(t *testing.T, events <-chan *pb.RecordEnvelope) func(func(*pb.RecordEnvelope) bool) {
	t.Helper()
	return func(yield func(*pb.RecordEnvelope) bool) {
		timer := time.NewTimer(6 * time.Second)
		defer timer.Stop()
		for {
			select {
			case rec, ok := <-events:
				if !ok || !yield(rec) {
					return
				}
			case <-timer.C:
				t.Fatal("timed out waiting for Pi records")
			}
		}
	}
}

func TestPiHelperProcess(t *testing.T) {
	sep := slices.Index(os.Args, "--")
	if sep == -1 || len(os.Args) < sep+4 || os.Args[sep+1] != "fake-pi" {
		return
	}
	scenario, args := os.Args[sep+2], os.Args[sep+3:]
	if suffix, ok := strings.CutPrefix(scenario, "catalog-"); ok {
		fakePiCatalog(t, suffix, args)
		os.Exit(0)
	}
	if slices.Equal(args, []string{"--version"}) {
		fmt.Println("0.84.1")
		os.Exit(0)
	}
	if len(args) >= 4 && args[0] == "--agent-dir" && args[2] == "auth" {
		fakeAuthCheck(t, scenario, args)
	}
	if strings.HasPrefix(scenario, "fork-") {
		fakeForkProcess(t, scenario, args)
	}
	if strings.HasPrefix(scenario, "managed") {
		fakeManagedProcess(t, scenario, args)
	}
	if len(args) < 2 || args[0] != "--mode" || args[1] != "rpc" {
		os.Exit(10)
	}
	if scenario == "lifecycle" || scenario == "legacy" {
		handle := os.Getenv("AGENTD_TEST_PI_SESSION")
		want := []string{"--mode", "rpc", "--session-dir", filepath.Dir(handle), "--session", handle,
			"--model", "local/test-model", "--append-system-prompt", "-Keep it short", "--thinking", "high"}
		if !slices.Equal(args, want) {
			os.Exit(11)
		}
	}
	if strings.HasPrefix(scenario, "provider") {
		checkPiProvider(t, args)
	}
	scanner := bufio.NewScanner(os.Stdin)
	active := false
	for scanner.Scan() {
		var req request
		if json.Unmarshal(scanner.Bytes(), &req) != nil || req.ID == "" {
			os.Exit(12)
		}
		switch req.Type {
		case "get_state":
			switch scenario {
			case "probe-timeout":
				time.Sleep(20 * time.Second)
			case "provider-rejected":
				fakeReply(req, "", "fixture open rejected")
			case "provider":
				path := filepath.Join(os.Getenv("AGENTD_TEST_PI_SESSION_DIR"), "native.jsonl")
				if err := os.WriteFile(path, []byte("{}\n"), 0o600); err != nil {
					t.Fatal(err)
				}
				state, _ := json.Marshal(sessionInfo{ID: "pi-id", File: path})
				fakeReply(req, string(state), "")
			case "probe-error":
				fakeReply(req, "", "raw-secret probe unavailable")
			case "unauthenticated":
				fakeReply(req, `{"sessionId":"pi-id","model":{"id":"test-model","provider":"local"}}`, "")
			default:
				handle := os.Getenv("AGENTD_TEST_PI_SESSION")
				if handle == "" {
					handle = "existing.jsonl"
				}
				fakeReply(req, fmt.Sprintf(`{"sessionId":"pi-id","sessionFile":%q,"isStreaming":false,
					"model":{"id":"test-model","name":"Test Model","provider":"local","contextWindow":64000}}`, handle), "")
			}
		case "get_session_stats":
			fakeReply(req, `{"tokens":{"input":200},"contextUsage":{"tokens":19,"contextWindow":64000}}`, "")
		case "get_available_models":
			fakeReply(req, `{"models":[{"id":"test-model","provider":"local","name":"Test Model","contextWindow":64000}]}`, "")
		case "prompt":
			if scenario == "upstream-rejected" {
				fakeReply(req, `{"error":{"code":"rate_limit_error","status":429,"request_id":"req-pi-429","retry_after":10}}`, "provider refused the prompt")
				continue
			}
			if req.Message == nil || active {
				os.Exit(13)
			}
			if scenario == "lifecycle" || scenario == "legacy" {
				if *req.Message != "Hello\nDetails\nFile: source main.go:12-15" ||
					!slices.Equal(req.Images, []image{{Type: "image", MIMEType: "image/png", Data: "aW1hZ2U="}}) {
					os.Exit(14)
				}
			}
			active = true
			fakeReply(req, `{"disposition":"started"}`, "")
			switch scenario {
			case "lifecycle", "legacy", "multi-turn", "multi-turn-legacy":
				fakeLifecycle(strings.HasSuffix(scenario, "legacy"))
				active = false
			case "multi_subturn":
				for _, raw := range []string{
					`{"type":"agent_start"}`,
					`{"type":"turn_start"}`,
					`{"type":"tool_execution_start","toolCallId":"t1","toolName":"bash","args":{"cmd":"cat notes.txt"}}`,
					`{"type":"tool_execution_end","toolCallId":"t1","toolName":"bash","result":{"ok":true},"isError":false}`,
					`{"type":"turn_end","message":{"role":"assistant","stopReason":"toolUse"}}`,
					`{"type":"turn_start"}`,
					`{"type":"message_update","assistantMessageEvent":{"type":"text_delta","delta":"DONE"}}`,
					`{"type":"turn_end","message":{"role":"assistant","stopReason":"stop"}}`,
					`{"type":"agent_end"}`,
				} {
					fmt.Println(raw)
				}
			case "extension":
				fmt.Println(`{"type":"extension_ui_request","id":"dialog","method":"confirm"}`)
			case "crash":
				os.Exit(1)
			case "tree":
				runTreeFixture()
			default:
				fmt.Println(`{"type":"agent_start"}`)
				fmt.Println(`{"type":"turn_start"}`)
			}
		case "steer", "follow_up":
			if !active {
				os.Exit(15)
			}
			fakeReply(req, `{"disposition":"queued"}`, "")
		case "abort":
			fakeReply(req, "", "")
			if active {
				active = false
				fmt.Println(`{"type":"turn_end","message":{"role":"assistant","stopReason":"aborted"}}`)
				fmt.Println(`{"type":"agent_end","willRetry":false}`)
				fmt.Println(`{"type":"agent_settled","aborted":true}`)
			}
		case "compact":
			if req.CustomInstructions == "retain decisions" && req.ID == "compact-accepted" {
				fakeReply(req, "{}", "")
			} else {
				fakeReply(req, "", "conversation too short")
			}
		case "extension_ui_response":
			if req.ID != "dialog" || !req.Cancelled {
				os.Exit(16)
			}
			fmt.Println(`{"type":"agent_settled"}`)
		default:
			os.Exit(17)
		}
	}
	os.Exit(0)
}

func fakeReply(req request, data, errText string) {
	resp := frame{ID: req.ID, Type: "response", Command: req.Type, Success: errText == ""}
	resp.Error, _ = json.Marshal(errText)
	if data != "" {
		resp.Data = json.RawMessage(data)
	}
	if json.NewEncoder(os.Stdout).Encode(resp) != nil {
		os.Exit(18)
	}
}

func fakeLifecycle(legacy bool) {
	for _, raw := range []string{
		`{"type":"agent_start"}`,
		`{"type":"turn_start"}`,
		`{"type":"message_update","assistantMessageEvent":{"type":"thinking_delta","delta":"Think"}}`,
		`{"type":"message_update","assistantMessageEvent":{"type":"text_delta","delta":"Hello"}}`,
		`{"type":"tool_execution_start","toolCallId":"t1","toolName":"read","args":{"path":"main.go"}}`,
		`{"type":"tool_execution_end","toolCallId":"t1","toolName":"read","result":{"ok":true},"isError":false}`,
		`{"type":"message_end","message":{"role":"assistant","stopReason":"stop","usage":{"input":13,"output":3,"cacheRead":2}}}`,
		`{"type":"turn_end","message":{"role":"assistant","stopReason":"stop"}}`,
		opaque,
	} {
		fmt.Println(raw)
	}
	if legacy {
		fmt.Println(`{"type":"agent_end"}`)
	} else {
		fmt.Println(`{"type":"agent_end","willRetry":false}`)
		fmt.Println(`{"type":"auto_compaction_end"}`)
		fmt.Println(`{"type":"agent_settled","aborted":false}`)
	}
}

func TestMultiSubturnToolLoopEndsOnlyAtAgentSettled(t *testing.T) {
	s := openFake(t, "multi_subturn", &pb.RunSpec{Prompt: "edit file"})
	var turnEnded int
	var textAfterEnd bool
	var sawText bool
	for rec := range drain(t, s.Events()) {
		if rec.GetSemanticEvent().GetKind() == pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA {
			sawText = true
			if turnEnded > 0 {
				textAfterEnd = true
			}
		}
		if rec.GetControlEvent().GetKind() == pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED {
			turnEnded++
			s.Close(t.Context(), false)
		}
	}
	if !sawText || textAfterEnd || turnEnded != 1 {
		t.Fatalf("sawText=%v textAfterEnd=%v turnEnded=%d, want 1 turn end after DONE text", sawText, textAfterEnd, turnEnded)
	}
}
