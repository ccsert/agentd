package pi

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"agentd.dev/agentd/internal/runtimes"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

const (
	effortIdle   = `{"sessionId":"current","isStreaming":false,"isCompacting":false,"pendingMessageCount":0,"thinkingLevel":"low"}`
	effortLevels = `{"levels":["low","high"]}`
)

type effortReply struct {
	name, data string
}

func effortSession(t *testing.T) *session {
	t.Helper()
	return &session{stop: make(chan struct{}), gate: make(chan struct{}, 1), calls: make(map[string]rpcCall), writes: make(chan request), stderr: &runtimes.StderrTail{}, nativeID: "current"}
}

func replyEffort(t *testing.T, s *session, want effortReply) request {
	t.Helper()
	select {
	case req := <-s.writes:
		if req.Type != want.name {
			t.Fatalf("sent %s, want %s", req.Type, want.name)
		}
		resp := frame{ID: req.ID, Type: "response", Command: req.Type, Success: true, Data: json.RawMessage(want.data)}
		if want.data == "reject" {
			resp.Success = false
			resp.ErrorMessage = "operation refused"
			resp.Data = nil
		}
		s.receive(resp, "")
		return req
	case <-time.After(time.Second * 2):
		t.Fatalf("missing %s", want.name)
	}
	return request{}
}

func TestLiveEffortConfirmation(t *testing.T) {
	const busy = pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_BUSY
	const unsupportedLevel = pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED
	const failed = pb.DeliveryStatus_DELIVERY_STATUS_FAILED
	levels := effortReply{"get_available_thinking_levels", effortLevels}
	idle := effortReply{"get_state", effortIdle}
	set := effortReply{"set_thinking_level", ""}
	for _, tc := range []struct {
		name     string
		replies  []effortReply
		status   pb.DeliveryStatus
		observed string
	}{
		{"busy", nil, busy, ""},
		{"unsupported", []effortReply{{"get_available_thinking_levels", `{"levels":["off"]}`}}, unsupportedLevel, ""},
		{"missing queue", []effortReply{levels, {"get_state", `{"sessionId":"current","isStreaming":false,"isCompacting":false}`}}, unsupportedLevel, ""},
		{"queued", []effortReply{levels, {"get_state", `{"sessionId":"current","isStreaming":false,"isCompacting":false,"pendingMessageCount":1}`}}, busy, ""},
		{"compacting", []effortReply{levels, {"get_state", `{"sessionId":"current","isStreaming":false,"isCompacting":true,"pendingMessageCount":0}`}}, busy, ""},
		{"streaming", []effortReply{levels, {"get_state", `{"sessionId":"current","isStreaming":true,"isCompacting":false,"pendingMessageCount":0}`}}, busy, ""},
		{"rejected", []effortReply{levels, idle, {"set_thinking_level", "reject"}}, failed, ""},
		{"clamped", []effortReply{levels, idle, set, idle}, failed, "low"},
		{"missing readback", []effortReply{levels, idle, set, {"get_state", `{"sessionId":"current"}`}}, failed, ""},
		{"changed session", []effortReply{levels, idle, set, {"get_state", `{"sessionId":"other","thinkingLevel":"high"}`}}, failed, ""},
		{"confirmed", []effortReply{levels, idle, set, {"get_state", `{"sessionId":"current","thinkingLevel":"high"}`}}, 0, "high"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := effortSession(t)
			s.busy = tc.name == "busy"
			if !s.EffectiveCapabilities().GetSupportsLiveEffort() {
				t.Fatal("missing live effort capability")
			}
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			var wg sync.WaitGroup
			defer func() { cancel(); wg.Wait() }()
			var got *pb.CommandResult
			var err error
			wg.Go(func() { got, err = s.SetReasoningEffort(ctx, "high") })
			for _, reply := range tc.replies {
				req := replyEffort(t, s, reply)
				if req.Type == "set_thinking_level" && req.Level != "high" {
					t.Fatalf("sent level %q", req.Level)
				}
			}
			wg.Wait()
			if err != nil || got == nil || got.Accepted != (tc.status == 0) || got.DeliveryStatus != tc.status || got.EffectiveReasoningEffort != tc.observed {
				t.Fatalf("outcome=%v error=%v", got, err)
			}
		})
	}
}

func TestLiveEffortSerializesTransactions(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	s := effortSession(t)
	var wg sync.WaitGroup
	defer func() { cancel(); wg.Wait() }()
	for _, level := range []string{"high", "low"} {
		wg.Go(func() {
			got, err := s.SetReasoningEffort(ctx, level)
			if err != nil || !got.GetAccepted() || got.GetEffectiveReasoningEffort() != level {
				t.Errorf("outcome=%v error=%v", got, err)
			}
		})
	}
	for range 2 {
		replyEffort(t, s, effortReply{"get_available_thinking_levels", effortLevels})
		replyEffort(t, s, effortReply{"get_state", effortIdle})
		set := replyEffort(t, s, effortReply{"set_thinking_level", ""})
		replyEffort(t, s, effortReply{"get_state", fmt.Sprintf(`{"sessionId":"current","thinkingLevel":%q}`, set.Level)})
	}
	wg.Wait()
}
