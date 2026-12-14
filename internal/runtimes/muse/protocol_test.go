package muse

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/google/uuid"
)

func TestMSPFixture(t *testing.T) {
	scenario := os.Getenv("AGENTD_MUSE_TEST_SERVER")
	if scenario == "" {
		return
	}
	decoder := json.NewDecoder(os.Stdin)
	encoder := json.NewEncoder(os.Stdout)
	cwd, _ := os.Getwd()
	handle := uuid.NewString()
	active := ""
	for {
		var req struct {
			ID, Method string
			Params     struct {
				CommandID, SessionID, TurnID, ExpectedTurnID, ApprovalMode string
				Config                                                     struct{ MCPServers map[string]object }
			}
		}
		if decoder.Decode(&req) != nil {
			os.Exit(0)
		}
		if req.ID == "" {
			continue
		}
		p := req.Params
		if req.Method != "initialize" {
			v, err := uuid.Parse(p.CommandID)
			if err != nil || v.Version() != 7 {
				os.Exit(3)
			}
		}
		result := object{"commandId": p.CommandID, "status": "accepted"}
		switch req.Method {
		case "initialize":
			if scenario == "invalid" {
				os.Stdout.WriteString("bad data\n")
				os.Exit(4)
			}
			result["serverInfo"] = object{"name": "muse"}
			result["grantedCapabilities"] = []string{"sessionMcp"}
		case "session/start":
			if p.ApprovalMode != "denyUnmatched" {
				os.Exit(5)
			}
			result["session"] = object{"sessionId": handle, "workspaceRoot": cwd, "status": "idle", "approvalMode": object{"mode": "denyUnmatched"}}
			if scenario == "ok" && p.Config.MCPServers["tool"]["transport"] == "streamableHttp" {
				result["admittedSessionMcpServers"] = []string{"tool"}
			}
		case "turn/start":
			active = uuid.NewString()
			result["turnId"] = active
			result["startedNewTurn"] = true
			result["disposition"] = "started"
		case "turn/steer":
			if p.ExpectedTurnID != active {
				os.Exit(6)
			}
			result["turnId"] = active
		case "turn/interrupt":
			if p.TurnID != active {
				os.Exit(7)
			}
			result["turnId"] = active
		case "session/leave":
		default:
			os.Exit(8)
		}
		encoder.Encode(object{"jsonrpc": "2.0", "id": req.ID, "result": result})
		if req.Method == "turn/start" {
			if scenario == "crash" {
				os.Exit(9)
			}
			encoder.Encode(object{"jsonrpc": "2.0", "method": "turn/completed", "params": object{"sessionId": "child", "turnId": active, "terminal": "completed"}})
		}
		if req.Method == "turn/interrupt" {
			encoder.Encode(object{"jsonrpc": "2.0", "method": "turn/completed", "params": object{"sessionId": handle, "turnId": active, "terminal": "cancelled"}})
		}
	}
}

func fixture(t *testing.T, scenario string) (*Driver, spi.OpenRequest) {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("AGENTD_MUSE_TEST_SERVER", scenario)
	return &Driver{executable: exe, prefix: []string{"-test.run=^TestMSPFixture$", "--"}}, spi.OpenRequest{ResolvedWorkdir: t.TempDir(), Spec: &pb.RunSpec{Prompt: "hello", McpServers: []*pb.McpServerSpec{{Name: "tool", Transport: "http", Endpoint: "http://localhost:9999", BearerToken: "secret-fixture"}}}}
}

func TestSteerAndCancel(t *testing.T) {
	d, req := fixture(t, "ok")
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	s, err := d.OpenSession(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close(context.Background(), true)
	for _, mode := range []pb.DeliveryMode{pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE, pb.DeliveryMode_DELIVERY_MODE_NOW} {
		r, err := s.Deliver(ctx, "command", nil, &pb.DeliverInputCommand{Mode: mode, Content: "note"})
		if err != nil || r.Accepted != (mode == pb.DeliveryMode_DELIVERY_MODE_NOW) {
			t.Fatal(err, r)
		}
	}
	if err = s.Abort(ctx, "stop"); err != nil {
		t.Fatal(err)
	}
	for {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case rec, ok := <-s.Events():
			if !ok || strings.Contains(rec.String(), "secret-fixture") {
				t.Fatal("unexpected stream end or secret")
			}
			if e := rec.GetControlEvent(); e.GetKind() == pb.ControlEventKind_CONTROL_EVENT_KIND_TURN_ENDED {
				if e.GetRunState() != pb.RunState_RUN_STATE_CANCELLED || e.GetForkAnchor() != "" {
					t.Fatal(e)
				}
				return
			}
		}
	}
}

func TestRejectIncompatible(t *testing.T) {
	for _, scenario := range []string{"invalid", "missing", "locked", "image", "auto", "fork"} {
		t.Run(scenario, func(t *testing.T) {
			d, req := fixture(t, scenario)
			switch scenario {
			case "locked":
				req.Spec.McpServers[0].Locked = true
			case "image":
				req.Spec.InputParts = []*pb.InputPart{{Kind: "image"}}
			case "auto":
				req.Spec.ApprovalMode = "auto"
			case "fork":
				req.Spec.ForkSession = true
			}
			if s, err := d.OpenSession(t.Context(), req); err == nil {
				s.Close(context.Background(), true)
				t.Fatal("unexpected acceptance")
			}
		})
	}
}

func TestProcessExit(t *testing.T) {
	d, req := fixture(t, "crash")
	req.Spec.McpServers = nil
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	s, err := d.OpenSession(ctx, req)
	if err != nil {
		return
	}
	defer s.Close(context.Background(), true)
	for {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case rec, ok := <-s.Events():
			if !ok {
				t.Fatal("missing terminal")
			}
			if c := rec.GetControlEvent(); c.GetKind() == pb.ControlEventKind_CONTROL_EVENT_KIND_RUN_TERMINAL {
				if c.GetFailure().GetCode() != pb.FailureCode_FAILURE_CODE_PROCESS_CRASHED {
					t.Fatal(c)
				}
				return
			}
		}
	}
}

func TestProjection(t *testing.T) {
	s := newSession(&pb.RunSpec{})
	s.handle = "root"
	s.turn = "t"
	for _, line := range []string{
		`{"jsonrpc":"2.0","method":"item/started","params":{"sessionId":"root","item":{"kind":"toolCall","callId":"a","tool":"read","args":"{}","turnId":"t"}}}`,
		`{"jsonrpc":"2.0","method":"item/completed","params":{"sessionId":"root","item":{"kind":"toolCall","callId":"a","tool":"read","visibleOutput":"data","status":"completed","turnId":"t"}}}`,
		`{"jsonrpc":"2.0","method":"session/tokenUsage","params":{"sessionId":"root","cumulative":{"promptTokens":31,"outputTokens":5}}}`,
	} {
		if _, err := s.receive(line, "", nil); err != nil {
			t.Fatal(err)
		}
	}
	if len(s.events) != 6 {
		t.Fatal("unexpected projections")
	}
	<-s.events
	start := (<-s.events).GetSemanticEvent()
	<-s.events
	end := (<-s.events).GetSemanticEvent()
	<-s.events
	usage := (<-s.events).GetControlEvent().GetUsage()
	if start.GetToolCallId() != "a" || start.GetArgumentsJson() != "{}" || end.GetToolCallId() != "a" || end.GetIsError() || end.GetResultJson() != `"data"` || usage.GetInputTokens() != 31 || usage.GetOutputTokens() != 5 {
		t.Fatal(start, end, usage)
	}
}
