package bottega

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestRejectedBeforeLaunch(t *testing.T) {
	for name, mutate := range map[string]func(*pb.RunSpec){
		"no consent":         func(sp *pb.RunSpec) { sp.ApprovalMode = "" },
		"ask":                func(sp *pb.RunSpec) { sp.ApprovalMode = "ask" },
		"missing provider":   func(sp *pb.RunSpec) { sp.ModelProvider = nil },
		"unknown wire":       func(sp *pb.RunSpec) { sp.ModelProvider.WireApi = 0 },
		"malformed endpoint": func(sp *pb.RunSpec) { sp.ModelProvider.BaseUrl = "no-relative" },
		"extra headers":      func(sp *pb.RunSpec) { sp.ModelProvider.Headers = map[string]string{"X": "foo"} },
		"inherit account":    func(sp *pb.RunSpec) { sp.UserConfigurationMode = "include" },
		"credentials":        func(sp *pb.RunSpec) { sp.RunCredentials = map[string]string{"FOO": "test"} },
		"fork":               func(sp *pb.RunSpec) { sp.ForkSession = true },
		"anchor":             func(sp *pb.RunSpec) { sp.ForkAnchor = "a" },
		"invalid handle":     func(sp *pb.RunSpec) { sp.NativeSessionHandle = "../x" },
		"mcp":                func(sp *pb.RunSpec) { sp.McpServers = []*pb.McpServerSpec{{}} },
		"attachment":         func(sp *pb.RunSpec) { sp.InputParts = []*pb.InputPart{{}} },
		"schema":             func(sp *pb.RunSpec) { sp.OutputSchemaJson = "{}" },
	} {
		t.Run(name, func(t *testing.T) {
			req := fixture(t)
			mutate(req.Spec)
			_, err := New("not-installed").OpenSession(t.Context(), req)
			var startup *spi.StartupError
			if !errors.As(err, &startup) || startup.Code != pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION {
				t.Fatalf("expected explicit refusal, got %v", err)
			}
		})
	}
}

func TestProtocolRejections(t *testing.T) {
	for _, tc := range []struct{ id, line string }{
		{"", `{"type":"ready","protocol":2}`},
		{"a", `{"type":"response","id":"b","result":{}}`},
		{"a", `{"type":"ready","protocol":1}`},
		{"a", `{"type":"input_dropped"}`},
		{"a", `{"type":"step","usage":{"input":-1}}`},
		{"a", `{"type":"turn_ended","outcome":"completed"}`},
		{"a", "bad json"},
	} {
		s := &session{frames: make(chan string, 1), events: make(chan *pb.RecordEnvelope, 8)}
		s.frames <- tc.line
		close(s.frames)
		if _, err := s.await(tc.id); err == nil {
			t.Errorf("accepted %s", tc.line)
		}
	}
}

func TestProjectionAndUsageSnapshot(t *testing.T) {
	s := &session{events: make(chan *pb.RecordEnvelope, 64)}
	for _, line := range []string{
		`{"type":"turn_started","inputId":"1"}`,
		`{"type":"said","who":"user","text":"input"}`,
		`{"type":"said","who":"agent","text":"output"}`,
		`{"type":"step","usage":{"input":1,"output":5,"cacheRead":3,"cacheWrite":2}}`,
		`{"type":"step","usage":{"input":2,"output":1,"cacheRead":1}}`,
		`{"type":"turn_ended","outcome":"completed"}`,
	} {
		if _, err := s.decode(line); err != nil {
			t.Fatal(err)
		}
	}
	s.terminal()
	var seq uint64
	var text string
	var snapshots []*pb.UsageMetrics
	var native int
	var terminal pb.RunState
	for r := range s.events {
		seq++
		if r.Seq != seq {
			t.Fatalf("sequence %d != %d", r.Seq, seq)
		}
		if r.GetNativeFrame() != nil {
			native++
		}
		if a := r.GetSemanticEvent(); a != nil {
			text += a.Text
		}
		c := r.GetControlEvent()
		switch c.GetKind() {
		case pb.ControlEventKind_CONTROL_EVENT_KIND_USAGE_REPORTED:
			snapshots = append(snapshots, c.GetUsage())
		case pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL:
			terminal = c.GetRunState()
		}
	}
	if text != "output" || native != 6 || terminal != pb.RunState_RUN_STATE_SUCCEEDED {
		t.Fatal(text, native, terminal)
	}
	if len(snapshots) != 2 || snapshots[0].InputTokens != 1 || snapshots[1].InputTokens != 3 || snapshots[1].OutputTokens != 6 || snapshots[1].CacheReadTokens != 4 {
		t.Fatal(snapshots)
	}
}

func TestCloseDuringHandshake(t *testing.T) {
	s := &session{stop: make(chan struct{}), done: make(chan struct{}), calls: make(chan call), events: make(chan *pb.RecordEnvelope, 8)}
	started := make(chan struct{})
	s.lifecycle.Go(func() { _ = s.loop(); close(s.done) })
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	result := make(chan error, 1)
	var lifecycle sync.WaitGroup
	lifecycle.Go(func() { result <- s.invoke(ctx, func() error { close(started); _, err := s.await(""); return err }) })
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	s.Close(ctx, true)
	lifecycle.Wait()
	if err := <-result; !errors.Is(err, errClosing) {
		t.Fatal(err)
	}
}

func TestDeliveryModes(t *testing.T) {
	s := &session{stop: make(chan struct{}), done: make(chan struct{}), calls: make(chan call), events: make(chan *pb.RecordEnvelope, 8)}
	s.lifecycle.Go(func() { _ = s.loop(); close(s.done) })
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	defer s.Close(ctx, true)
	for _, tc := range []struct {
		mode   pb.DeliveryMode
		status pb.DeliveryStatus
		turn   string
	}{
		{pb.DeliveryMode_DELIVERY_MODE_NOW, pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_NO_ACTIVE_TURN, ""},
		{pb.DeliveryMode_DELIVERY_MODE_INTERRUPT, pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED, ""},
		{pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE, pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_BUSY, "running"},
		{pb.DeliveryMode_DELIVERY_MODE_AFTER_TURN, pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_BUSY, "running"},
	} {
		if err := s.invoke(ctx, func() error { s.turn = tc.turn; return nil }); err != nil {
			t.Fatal(err)
		}
		got, err := s.Deliver(ctx, "cmd", nil, &pb.DeliverInputCommand{Mode: tc.mode, Content: "msg"})
		if err != nil || got.GetAccepted() || got.GetDeliveryStatus() != tc.status {
			t.Fatalf("mode %v: %v %v", tc.mode, got, err)
		}
	}
}
