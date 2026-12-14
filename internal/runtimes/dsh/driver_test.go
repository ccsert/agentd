package dsh

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestDSHCapabilityBoundaries(t *testing.T) {
	d := New(filepath.Join(t.TempDir(), "missing"))
	desc, err := d.Probe(t.Context(), pb.ProbeLevel_PROBE_LEVEL_MODELS)
	if err != nil || desc.GetInstalled() || desc.GetRuntimeId() != "dsh-native" || desc.GetProtocolFamily() != pb.ProtocolFamily_PROTOCOL_FAMILY_DSH ||
		desc.Capabilities.SupportsMcpStdio || !desc.Capabilities.SupportsResume || !desc.Capabilities.SupportsUserQuestions {
		t.Fatal(desc, err)
	}
	for _, spec := range []*pb.RunSpec{
		{McpServers: []*pb.McpServerSpec{{Name: "server"}}}, {ForkSession: true}, {UserConfigurationMode: "exclude"},
		{Skills: []*pb.SkillSpec{{}}}, {ModelProvider: &pb.ModelProviderConfig{}}, {ApprovalMode: "unknown"},
		{SystemInstructions: "system"}, {RunCredentials: map[string]string{"DSH_PERMISSION_MODE": "unsafe"}},
		{InputParts: []*pb.InputPart{{Kind: "image"}}},
	} {
		_, err = d.OpenSession(t.Context(), spi.OpenRequest{Spec: spec})
		var se *spi.StartupError
		if !errors.As(err, &se) || se.Code != pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION {
			t.Fatalf("%v: %v", spec, err)
		}
	}
	_, err = d.OpenSession(t.Context(), spi.OpenRequest{Spec: &pb.RunSpec{NativeSessionHandle: "../unknown"}, SessionStoreDir: t.TempDir()})
	var se *spi.StartupError
	if !errors.As(err, &se) || se.Code != pb.FailureCode_FAILURE_CODE_RESUME_UNSAFE {
		t.Fatal(err)
	}
}

func TestSessionWaitOwnsRootCompletion(t *testing.T) {
	s := newSession(spi.OpenRequest{Spec: &pb.RunSpec{}}, "root", true)
	s.dispatch(command{text: "hello", reply: make(chan error, 1)})
	ack := func(body string) {
		t.Helper()
		req := (<-s.writes).(request)
		s.receive(fmt.Sprintf(`{"jsonrpc":"2.0","id":%q,"result":%s}`, req.ID, body))
	}
	ack(`{"messageId":"m"}`)
	for _, line := range []string{
		`{"jsonrpc":"2.0","method":"subagent.started","params":{"parentSessionId":"root","childSessionId":"child"}}`,
		`{"jsonrpc":"2.0","method":"subagent.started","params":{"parentSessionId":"child","childSessionId":"nested"}}`,
		`{"jsonrpc":"2.0","method":"session.event","params":{"sessionId":"nested","event":{"type":"assistant/message","data":{"message":{"content":[{"type":"text","text":"nested reply"}]},"usage":{"inputTokens":15}}}}}`,
		`{"jsonrpc":"2.0","method":"session.event","params":{"sessionId":"foreign","event":{"type":"assistant/message","data":{"message":{"content":[{"type":"text","text":"foreign reply"}]}}}}}`,
		`{"jsonrpc":"2.0","method":"session.event","params":{"sessionId":"nested","event":{"type":"turn/end","data":{"reason":{"kind":"completed"}}}}}`,
		`{"jsonrpc":"2.0","method":"session.status","params":{"sessionId":"root","status":"idle"}}`,
	} {
		s.receive(line)
	}
	if s.turn == "" || s.reason != "" {
		t.Fatal("child or idle prematurely completed root")
	}
	ack(`{}`)
	s.finish()
	var nested, failed bool
	var seq uint64
	for rec := range s.events {
		seq++
		if rec.Seq != seq || strings.Contains(rec.String(), "foreign") {
			t.Fatal(rec)
		}
		if rec.GetSemanticEvent().GetText() == "nested reply" {
			nested = strings.Join(rec.AgentPath, "/") == "child/nested"
		}
		if rec.GetControlEvent().GetKind() == pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED {
			failed = rec.GetControlEvent().RunState == pb.RunState_RUN_STATE_FAILED
		}
	}
	if !nested || !failed || s.usage.GetInputTokens() != 15 || !s.usage.IncludesChildren {
		t.Fatal(nested, failed, s.usage)
	}
}

func TestApprovalAndQuestionCallbacks(t *testing.T) {
	for _, mode := range []string{"ask", "auto_safe", "unattended", "auto"} {
		s := newSession(spi.OpenRequest{Spec: &pb.RunSpec{ApprovalMode: mode, InteractionTimeoutSeconds: 1}}, "root", true)
		s.turn = "turn"
		s.receive(`{"jsonrpc":"2.0","method":"approval/request","id":1,"params":{"sessionId":"root","toolName":"write"}}`)
		allowed := mode == "auto" || mode == "ask"
		if mode == "auto_safe" || mode == "ask" {
			id := (<-s.events).GetNativeFrame()
			if id == nil {
				t.Fatal("missing native frame")
			}
			req := (<-s.events).GetControlEvent().GetInteraction()
			cmd := &pb.AnswerInteractionCommand{RequestId: req.GetRequestId(), Approved: true}
			if mode == "auto_safe" {
				s.expire(time.Now().Add(2 * time.Second))
			} else if err := s.answer(cmd); err != nil {
				t.Fatal(err)
			}
			if s.answer(cmd) == nil {
				t.Fatal("accepted stale decision")
			}
		}
		if len(s.writes) != 1 {
			t.Fatal(mode, "missing reply")
		}
		msg, _ := json.Marshal(<-s.writes)
		if strings.Contains(string(msg), "allowed-once") != allowed || !strings.Contains(string(msg), `"id":1`) {
			t.Fatal(mode, string(msg))
		}
	}
	s := newSession(spi.OpenRequest{Spec: &pb.RunSpec{ApprovalMode: "ask"}}, "root", true)
	s.turn = "turn"
	s.receive(`{"jsonrpc":"2.0","method":"user-question/ask","id":"q","params":{"sessionId":"root","requestId":"x","questions":[{"id":"a","question":"First?"},{"id":"b","question":"Second?"}]}}`)
	for _, answer := range []string{"one", "two"} {
		if len(s.pending) != 1 {
			t.Fatal("expected one pending question")
		}
		var id string
		for key := range s.pending {
			id = key
		}
		if err := s.answer(&pb.AnswerInteractionCommand{RequestId: id, AnswerText: answer}); err != nil {
			t.Fatal(err)
		}
	}
	msg, _ := json.Marshal(<-s.writes)
	if !strings.Contains(string(msg), `"custom":"one"`) || !strings.Contains(string(msg), `"custom":"two"`) {
		t.Fatal(string(msg))
	}
}

func TestCancelledOpen(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := New("").OpenSession(ctx, spi.OpenRequest{Spec: &pb.RunSpec{}}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
