package cursor

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

const (
	startedKind  = pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_STARTED
	endedKind    = pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED
	terminalKind = pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL
	openedKind   = pb.ControlEventKind_CONTROL_EVENT_KIND_SESSION_OPENED
	usageKind    = pb.ControlEventKind_CONTROL_EVENT_KIND_USAGE_REPORTED
	confirmed    = pb.CleanupState_CLEANUP_STATE_CONFIRMED
)

var fixtureFrames = []string{
	` {"type":"system","subtype":"init","session_id":"cursor-test","model":"fixture"} `,
	`{"type":"thinking","subtype":"delta","text":"Thinking"}`,
	`{"type":"assistant","message":{"content":[{"type":"text","text":"I will"}]},"timestamp_ms":123}`,
	`{"type":"assistant","message":{"content":[{"type":"text","text":" read."}]},"timestamp_ms":124}`,
	`{"type":"assistant","message":{"content":[{"type":"text","text":"I will read."}]},"timestamp_ms":125,"model_call_id":"tool-step"}`,
	`{"type":"tool_call","subtype":"started","call_id":"tool-1","tool_call":{"readToolCall":{"args":{ "path": "main.go" }}}}`,
	`{"type":"tool_call","subtype":"completed","call_id":"tool-1","tool_call":{"readToolCall":{"result":{"error":{"message":"missing"}}}}}`,
	`{"type":"assistant","delta":" Then"}`,
	`{"type":"assistant","subtype":"delta","text":" done."}`,
	`{"type":"assistant","message":{"content":[{"type":"text","text":"I will read. Then done."}]}}`,
	`{ "type": "future_event", "opaque": [1,{"key":"value"}] }` + "\r",
	`{"type":"result","subtype":"success","session_id":"cursor-test","result":"I will read. Then done.","usage":{"inputTokens":7,"outputTokens":3,"cacheReadTokens":2,"cacheWriteTokens":1}}`,
}

func fakeDriver(t *testing.T) *Driver {
	t.Helper()
	t.Setenv("GORACE", "atexit_sleep_ms=0")
	d := NewWithExecutable("cursor", os.Args[0])
	d.prefixArgs = []string{"-test.run=^TestCursorHelperProcess$", "--", "fake-cursor"}
	return d
}

func openFake(t *testing.T, spec *pb.RunSpec) spi.RuntimeSession {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel() // The session must outlive the opening RPC.
	s, err := fakeDriver(t).OpenSession(ctx, spi.OpenRequest{Spec: spec, ResolvedWorkdir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
		defer cancel()
		if state := s.Close(ctx, true); state != confirmed {
			t.Errorf("cleanup = %s", state)
		}
	})
	return s
}

func TestProbe(t *testing.T) {
	d := fakeDriver(t)
	desc, err := d.Probe(t.Context(), pb.ProbeLevel_PROBE_LEVEL_LOCAL)
	if err != nil || !desc.GetInstalled() || desc.GetVersion() != "2026.04.01-fixture" ||
		desc.GetRuntimeId() != "cursor" || desc.GetProtocolFamily() != pb.ProtocolFamily_PROTOCOL_FAMILY_CURSOR ||
		desc.GetSource() != "builtin" || desc.GetExecutablePath() == "" {
		t.Fatalf("probe = %v, %v", desc, err)
	}
	caps := desc.GetCapabilities()
	if !caps.GetSupportsResume() || caps.GetSupportsSteer() || caps.GetSupportsWithdraw() ||
		caps.GetDurableNativeQueue() || caps.GetSupportsCompact() || caps.GetSupportsFork() ||
		caps.GetSupportsSessionList() || caps.GetSupportsImageInput() || caps.GetSupportsUserQuestions() ||
		caps.GetSupportsMcpHttp() || caps.GetSupportsMcpStdio() ||
		caps.GetAttributionTier() != pb.AttributionTier_ATTRIBUTION_TIER_OPAQUE {
		t.Fatalf("capabilities = %v", caps)
	}
	missing := NewWithExecutable("cursor", filepath.Join(t.TempDir(), "missing-cursor"))
	desc, err = missing.Probe(t.Context(), pb.ProbeLevel_PROBE_LEVEL_LOCAL)
	if err != nil || desc.GetInstalled() || desc.GetVersion() != "" {
		t.Fatalf("missing probe = %v, %v", desc, err)
	}
	for _, driver := range []*Driver{d, missing} {
		for _, level := range []pb.ProbeLevel{pb.ProbeLevel_PROBE_LEVEL_LOCAL, pb.ProbeLevel_PROBE_LEVEL_ACCOUNT, pb.ProbeLevel_PROBE_LEVEL_MODELS} {
			desc, err := driver.Probe(t.Context(), level)
			wantUnsupported := driver == d && level == pb.ProbeLevel_PROBE_LEVEL_MODELS
			if (desc.GetModelCatalogState() == pb.ModelCatalogState_MODEL_CATALOG_STATE_UNSUPPORTED) != wantUnsupported {
				t.Fatalf("catalog at %v: %v", level, desc)
			}
			if err != nil || desc.GetAuthState() != pb.RuntimeAuthState_RUNTIME_AUTH_STATE_NOT_PROBED ||
				!desc.GetProbedAt().IsValid() || desc.GetAuthenticated() || desc.GetProbeError() != "" {
				t.Fatalf("probe at %v: %v, %v", level, desc, err)
			}
		}
	}
	if got := New("cursor").executable; got != "cursor-agent" {
		t.Fatalf("default executable = %q", got)
	}
}

func TestStreamingTurn(t *testing.T) {
	s := openFake(t, &pb.RunSpec{
		RunId: "run", SessionId: "session", InputId: "initial", Prompt: "-leading-option", Model: "fixture",
		InputParts: []*pb.InputPart{{Kind: "text", Text: "Details"}, {Kind: "file_ref", Path: "main.go", Label: "source", StartLine: 2, EndLine: 4}},
	})
	var wire, projections []string
	var end, usage *pb.ControlEvent
	var seq uint64
	var turnID string
	for _, rec := range through(t, s, endedKind) {
		seq++
		if rec.GetSeq() != seq || rec.GetStreamId() != s.StreamID() || rec.GetRunId() != "run" ||
			rec.GetSessionId() != "session" || rec.GetObservedAt() == nil || rec.GetTurnId() == "" {
			t.Fatalf("record = %v", rec)
		}
		if turnID == "" {
			turnID = rec.GetTurnId()
		} else if turnID != rec.GetTurnId() {
			t.Fatalf("turn identity changed: %v", rec)
		}
		if native := rec.GetNativeFrame(); native != nil {
			if native.GetProtocolFamily() != pb.ProtocolFamily_PROTOCOL_FAMILY_CURSOR ||
				native.GetDirection() != pb.FrameDirection_FRAME_DIRECTION_INBOUND || rec.GetNativeSessionId() != "cursor-test" {
				t.Fatalf("native record = %v", rec)
			}
			wire = append(wire, native.GetRawJson())
		}
		if ev := rec.GetSemanticEvent(); ev != nil {
			switch ev.GetKind() {
			case pb.SemanticEventKind_SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA,
				pb.SemanticEventKind_SEMANTIC_EVENT_KIND_REASONING_DELTA:
				projections = append(projections, ev.GetText())
			case pb.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_STARTED:
				if ev.GetToolCallId() != "tool-1" || ev.GetToolName() != "readToolCall" ||
					ev.GetArgumentsJson() != `{ "path": "main.go" }` {
					t.Fatalf("tool start = %v", ev)
				}
				projections = append(projections, "tool start")
			case pb.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_COMPLETED:
				if ev.GetToolCallId() != "tool-1" || ev.GetResultJson() != `{"error":{"message":"missing"}}` || !ev.GetIsError() {
					t.Fatalf("tool finish = %v", ev)
				}
				projections = append(projections, "tool finish")
			}
		}
		ev := rec.GetControlEvent()
		switch ev.GetKind() {
		case openedKind:
			projections = append(projections, "opened")
			if ev.GetMessage() != "fixture" || !ev.GetCapabilities().GetSupportsResume() {
				t.Fatalf("session opened = %v", ev)
			}
		case usageKind:
			usage = ev
			projections = append(projections, "usage")
		case endedKind:
			end = ev
		}
	}
	if !slices.Equal(wire, fixtureFrames) {
		t.Fatalf("native frames changed: %q", wire)
	}
	want := []string{"opened", "Thinking", "I will", " read.", "tool start", "tool finish", " Then", " done.", "usage"}
	if !slices.Equal(projections, want) {
		t.Fatalf("projections = %q, want %q", projections, want)
	}
	if u := usage.GetUsage(); u.GetInputTokens() != 7 || u.GetOutputTokens() != 3 ||
		u.GetCacheReadTokens() != 2 || u.GetCacheWriteTokens() != 1 {
		t.Fatalf("usage = %v", u)
	}
	if end.GetRunState() != pb.RunState_RUN_STATE_SUCCEEDED || end.GetInputId() != "initial" || s.NativeSessionHandle() != "cursor-test" {
		t.Fatalf("ended = %v, handle = %q", end, s.NativeSessionHandle())
	}
	if state := s.Close(t.Context(), false); state != confirmed {
		t.Fatalf("cleanup = %s", state)
	}
	terminal := through(t, s, terminalKind)
	ev := terminal[len(terminal)-1].GetControlEvent()
	if ev.GetRunState() != pb.RunState_RUN_STATE_SUCCEEDED || ev.GetCleanupState() != confirmed ||
		ev.GetUsage().GetInputTokens() != 7 {
		t.Fatalf("terminal = %v", ev)
	}
	if _, ok := <-s.Events(); ok {
		t.Fatal("stream remained open after terminal")
	}
}

func TestResumeAndInterrupt(t *testing.T) {
	s := openFake(t, &pb.RunSpec{Prompt: "first"})
	first := through(t, s, endedKind)
	initial := first[len(first)-1]
	if initial.GetControlEvent().GetRunState() != pb.RunState_RUN_STATE_SUCCEEDED {
		t.Fatalf("first turn = %v", initial)
	}
	deliver(t, s, "block-resumed", pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE, pb.DeliveryStatus_DELIVERY_STATUS_STARTED)
	frames := throughNative(t, s, "blocking")
	waiting := frames[len(frames)-1]
	if waiting.GetNativeSessionId() != "cursor-test" || waiting.GetTurnId() == initial.GetTurnId() {
		t.Fatalf("resumed turn = %v", waiting)
	}
	deliver(t, s, "unwanted", pb.DeliveryMode_DELIVERY_MODE_NOW, pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED)
	deliver(t, s, "unwanted", pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE, pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_BUSY)
	deliver(t, s, "unwanted", pb.DeliveryMode_DELIVERY_MODE_AFTER_TURN, pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_BUSY)
	deliver(t, s, "replacement", pb.DeliveryMode_DELIVERY_MODE_INTERRUPT, pb.DeliveryStatus_DELIVERY_STATUS_INTERRUPTED_AND_STARTED)

	cancelled := through(t, s, endedKind)
	old := cancelled[len(cancelled)-1]
	if old.GetTurnId() != waiting.GetTurnId() || old.GetControlEvent().GetRunState() != pb.RunState_RUN_STATE_CANCELLED ||
		old.GetControlEvent().GetFailure().GetCode() != pb.FailureCode_FAILURE_CODE_CANCELLED {
		t.Fatalf("interrupt did not cancel the active turn: %v", old)
	}
	replacement := through(t, s, endedKind)
	final := replacement[len(replacement)-1]
	if final.GetTurnId() == old.GetTurnId() || final.GetControlEvent().GetCommandId() != "command-replacement" ||
		final.GetControlEvent().GetRunState() != pb.RunState_RUN_STATE_SUCCEEDED {
		t.Fatalf("replacement = %v", final)
	}
}

func TestExplicitResumeAndAbort(t *testing.T) {
	s := openFake(t, &pb.RunSpec{Prompt: "block-resumed", NativeSessionHandle: "cursor-test"})
	throughNative(t, s, "blocking")
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	if err := s.Abort(ctx, "requested stop"); err != nil {
		t.Fatal(err)
	}
	ended := through(t, s, endedKind)
	if ev := ended[len(ended)-1].GetControlEvent(); ev.GetFailure().GetMessage() != "requested stop" {
		t.Fatalf("abort = %v", ev)
	}
	deliver(t, s, "replacement", pb.DeliveryMode_DELIVERY_MODE_AFTER_TURN, pb.DeliveryStatus_DELIVERY_STATUS_STARTED)
	through(t, s, endedKind)
}

func TestCloseStopsActiveTurn(t *testing.T) {
	s := openFake(t, &pb.RunSpec{Prompt: "block-resumed", NativeSessionHandle: "cursor-test"})
	throughNative(t, s, "blocking")
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	if state := s.Close(ctx, true); state != confirmed {
		t.Fatalf("cleanup = %s", state)
	}
	recs := through(t, s, terminalKind)
	if ev := recs[len(recs)-1].GetControlEvent(); ev.GetRunState() != pb.RunState_RUN_STATE_CANCELLED || ev.GetCleanupState() != confirmed {
		t.Fatalf("terminal = %v", ev)
	}
}

func TestRefusesUnsupportedBeforeSpawn(t *testing.T) {
	d := NewWithExecutable("cursor", filepath.Join(t.TempDir(), "must-not-look-up"))
	for name, spec := range map[string]*pb.RunSpec{
		"fork":  {ForkSession: true},
		"mcp":   {McpServers: []*pb.McpServerSpec{{Name: "test"}}},
		"image": {InputParts: []*pb.InputPart{{Kind: "image"}}},
		"host":  {UserQuestionsMode: "host"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := d.OpenSession(t.Context(), spi.OpenRequest{Spec: spec})
			if err == nil || !strings.Contains(err.Error(), pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION.String()) {
				t.Fatalf("expected refusal before executable lookup, got %v", err)
			}
		})
	}
	s := openFake(t, &pb.RunSpec{})
	res, err := s.Deliver(t.Context(), "unsupported", nil, &pb.DeliverInputCommand{
		Mode: pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE, Parts: []*pb.InputPart{{Kind: "image"}},
	})
	if err != nil || res.GetAccepted() || res.GetDeliveryStatus() != pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED ||
		res.GetFailure().GetCode() != pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION {
		t.Fatalf("image delivery = %v, %v", res, err)
	}
	deliver(t, s, "first", pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE, pb.DeliveryStatus_DELIVERY_STATUS_STARTED)
	through(t, s, endedKind)
}

func TestProcessCrashAndResultError(t *testing.T) {
	for prompt, code := range map[string]pb.FailureCode{
		"crash":        pb.FailureCode_FAILURE_CODE_PROCESS_CRASHED,
		"error-result": pb.FailureCode_FAILURE_CODE_INTERNAL,
	} {
		t.Run(prompt, func(t *testing.T) {
			s := openFake(t, &pb.RunSpec{Prompt: prompt})
			for _, k := range []pb.ControlEventKind{endedKind, terminalKind} {
				recs := through(t, s, k)
				if ev := recs[len(recs)-1].GetControlEvent(); ev.GetRunState() != pb.RunState_RUN_STATE_FAILED ||
					ev.GetFailure().GetCode() != code {
					t.Fatalf("failed event = %v, want %s", ev, code)
				}
			}
			if _, ok := <-s.Events(); ok {
				t.Fatal("stream remained open after failure")
			}
		})
	}
}

func TestBackpressureRetainsNativeFrames(t *testing.T) {
	s := openFake(t, &pb.RunSpec{Prompt: "burst"})
	var count int
	for _, rec := range through(t, s, endedKind) {
		if frame := rec.GetNativeFrame(); frame.GetFrameType() == "burst" {
			if frame.GetRawJson() != fmt.Sprintf(`{"type":"burst","index":%d}`, count) {
				t.Fatalf("burst frame %d = %q", count, frame.GetRawJson())
			}
			count++
		}
	}
	if count != 700 {
		t.Fatalf("burst native frame count = %d", count)
	}
}

func deliver(t *testing.T, s spi.RuntimeSession, text string, mode pb.DeliveryMode, want pb.DeliveryStatus) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	res, err := s.Deliver(ctx, "command-"+text, &pb.ActorRef{ActorId: "user"}, &pb.DeliverInputCommand{
		InputId: "input-" + text, Content: text, Mode: mode,
	})
	accepted := want == pb.DeliveryStatus_DELIVERY_STATUS_STARTED || want == pb.DeliveryStatus_DELIVERY_STATUS_INTERRUPTED_AND_STARTED
	if err != nil || res.GetDeliveryStatus() != want || res.GetAccepted() != accepted {
		t.Fatalf("deliver %s = %v, %v, want %s", mode, res, err, want)
	}
}

func through(t *testing.T, s spi.RuntimeSession, kind pb.ControlEventKind) []*pb.RecordEnvelope {
	t.Helper()
	return readUntil(t, s, kind.String(), func(rec *pb.RecordEnvelope) bool {
		return rec.GetControlEvent().GetKind() == kind
	})
}

func throughNative(t *testing.T, s spi.RuntimeSession, kind string) []*pb.RecordEnvelope {
	t.Helper()
	return readUntil(t, s, kind, func(rec *pb.RecordEnvelope) bool {
		return rec.GetNativeFrame().GetFrameType() == kind
	})
}

func readUntil(t *testing.T, s spi.RuntimeSession, name string, match func(*pb.RecordEnvelope) bool) []*pb.RecordEnvelope {
	t.Helper()
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	var records []*pb.RecordEnvelope
	for {
		select {
		case record, ok := <-s.Events():
			if !ok {
				t.Fatalf("stream ended before %s: %v", name, records)
			}
			records = append(records, record)
			if match(record) {
				return records
			}
		case <-timer.C:
			t.Fatalf("timed out waiting for %s: %v", name, records)
		}
	}
}

func TestCursorHelperProcess(t *testing.T) {
	marker := slices.Index(os.Args, "fake-cursor")
	if marker < 0 {
		return
	}
	args := os.Args[marker+1:]
	if slices.Equal(args, []string{"--version"}) {
		fmt.Println("2026.04.01-fixture")
		os.Exit(0)
	}
	separator := slices.Index(args, "--")
	if separator < 0 || len(args) != separator+2 {
		os.Exit(90)
	}
	prompt := args[separator+1]
	if wire := os.Getenv("AGENTD_TEST_CURSOR_PROVIDER"); wire != "" {
		if !checkCursorProvider(wire, prompt, args) {
			os.Exit(94)
		}
		if prompt == os.Getenv("AGENTD_TEST_CURSOR_PROMPT") {
			prompt = "first"
		}
	}
	expected := []string{"-p", "--output-format", "stream-json", "--stream-partial-output", "--force"}
	switch prompt {
	case "-leading-option\nDetails\nFile: source main.go:2-4":
		expected = append(expected, "--model", "fixture")
	case "block-resumed", "replacement":
		expected = append(expected, "--resume", "cursor-test")
	}
	if !slices.Equal(args[:separator], expected) {
		os.Exit(91)
	}
	switch prompt {
	case "-leading-option\nDetails\nFile: source main.go:2-4":
		// The final frame need not have a newline.
		fmt.Print(strings.Join(fixtureFrames, "\n"))
	case "first", "replacement":
		fmt.Println(`{"type":"system","subtype":"init","session_id":"cursor-test"}`)
		fmt.Println(`{"type":"result","subtype":"success","session_id":"cursor-test","result":"OK"}`)
	case "block-resumed":
		fmt.Println(`{"type":"system","subtype":"init","session_id":"cursor-test"}`)
		fmt.Println(`{"type":"blocking"}`)
		time.Sleep(30 * time.Second)
		os.Exit(92)
	case "crash":
		fmt.Println(`{"type":"system","subtype":"init","session_id":"cursor-test"}`)
		os.Exit(17)
	case "error-result":
		fmt.Println(`{"type":"result","subtype":"error","is_error":true,"error":{"message":"fixture failure"}}`)
		os.Exit(19)
	case "burst":
		for i := range 700 {
			fmt.Printf("{\"type\":\"burst\",\"index\":%d}\n", i)
		}
		fmt.Println(`{"type":"result","subtype":"success","session_id":"cursor-test"}`)
	default:
		os.Exit(93)
	}
	os.Exit(0)
}
