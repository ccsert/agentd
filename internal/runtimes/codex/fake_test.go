package codex

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"testing"
)

func TestCodexFakeAppServer(t *testing.T) {
	scenario := os.Getenv("AGENTD_CODEX_FAKE_APP_SERVER")
	if scenario == "" {
		return
	}
	if i := slices.Index(os.Args, "--"); i < 0 {
		t.Fatal("missing fake server argv")
	} else if slices.Equal(os.Args[i+1:], []string{"--version"}) {
		fmt.Println("codex-cli fake")
		os.Exit(0)
	} else if strings.HasPrefix(scenario, "catalog-") && slices.Equal(os.Args[i+1:], []string{"login", "status"}) {
		os.Exit(1)
	} else if scenario == "account-rpc-error" && slices.Equal(os.Args[i+1:], []string{"login", "status"}) {
		fmt.Fprintln(os.Stderr, "Logged in using ChatGPT (raw-secret)")
		os.Exit(0)
	} else if !slices.Equal(os.Args[i+1:], []string{"app-server", "--listen", "stdio://"}) &&
		!((scenario == "persistent" || scenario == "dual-home") && len(os.Args) > i+4 &&
			slices.Equal(os.Args[i+1:i+5], []string{"app-server", "--listen", "stdio://", "-c"})) {
		t.Fatalf("unexpected fake server argv: %q", os.Args[i+1:])
	}

	server := fakeServer{t: t, scenario: scenario, in: json.NewDecoder(os.Stdin), out: json.NewEncoder(os.Stdout)}
	server.run()
	os.Exit(0)
}

type fakeServer struct {
	t        *testing.T
	scenario string
	in       *json.Decoder
	out      *json.Encoder
	active   string
	turns    int
}

func (s *fakeServer) receive() (rpcMessage, error) {
	var msg rpcMessage
	if err := s.in.Decode(&msg); err != nil {
		return msg, err
	}
	return msg, nil
}

func (s *fakeServer) expect(method string) rpcMessage {
	s.t.Helper()
	msg, err := s.receive()
	if err != nil || msg.Method != method {
		s.t.Fatalf("expected %s, got %s (%v)", method, msg.Method, err)
	}
	return msg
}

func (s *fakeServer) run() {
	init := s.expect("initialize")
	var params struct {
		ClientInfo   struct{ Name string }          `json:"clientInfo"`
		Capabilities struct{ ExperimentalApi bool } `json:"capabilities"`
	}
	if err := json.Unmarshal(init.Params, &params); err != nil ||
		params.ClientInfo.Name != "agentd" || !params.Capabilities.ExperimentalApi {
		s.t.Fatalf("bad initialize parameters: %s", init.Params)
	}
	if s.scenario == "initialize-error" {
		s.send(rpcMessage{ID: init.ID, Error: &rpcError{Code: -32603, Message: "raw-secret initialize error"}})
		return
	}
	s.reply(init.ID, map[string]string{"userAgent": "codex-fake"})
	if frame := s.expect("initialized"); len(frame.ID) != 0 {
		s.t.Fatal("initialized should be a notification")
	}
	for {
		msg, err := s.receive()
		if errors.Is(err, io.EOF) {
			return
		}
		if err != nil {
			s.t.Fatal(err)
		}
		s.handle(msg)
	}
}

func (s *fakeServer) handle(msg rpcMessage) {
	if strings.HasPrefix(s.scenario, "inventory-") {
		s.inventoryReply(msg)
		return
	}
	if strings.HasPrefix(s.scenario, "catalog-") && s.catalogReply(msg) {
		return
	}
	if s.scenario == "dual-home" {
		s.dualHomeSession(msg)
		return
	}
	if s.scenario == "persistent" {
		s.persistentSession(msg)
		return
	}
	if strings.HasPrefix(s.scenario, "model-switch") {
		s.modelSwitchSession(msg)
		return
	}
	switch msg.Method {
	case "thread/start", "thread/resume":
		s.open(msg)
	case "thread/fork":
		s.fork(msg)
	case "thread/turns/list":
		var req struct {
			ThreadID, SortDirection, ItemsView string
			Limit                              int
		}
		if json.Unmarshal(msg.Params, &req) != nil || req.ThreadID != "forked" || req.SortDirection != "desc" || req.ItemsView != "notLoaded" || req.Limit != 1 {
			s.t.Fatalf("incorrect fork readback: %s", msg.Params)
		}
		id := "first"
		if s.scenario == "fork-ignored" {
			id = "last"
		}
		s.reply(msg.ID, map[string]any{"data": []map[string]string{{"id": id}}})
	case "thread/list":
		s.listThreads(msg)
	case "thread/compact/start":
		s.compact(msg)
	case "turn/start":
		s.start(msg)
	case "turn/steer":
		var request struct {
			ThreadID       string                        `json:"threadId"`
			ExpectedTurnID string                        `json:"expectedTurnId"`
			Input          []struct{ Type, Text string } `json:"input"`
		}
		if json.Unmarshal(msg.Params, &request) != nil || request.ThreadID != "root" ||
			s.active == "" || request.ExpectedTurnID != s.active || len(request.Input) == 0 {
			s.t.Fatalf("bad steer parameters: %s", msg.Params)
		}
		if s.scenario == "multimodal" {
			s.expectTurnInput(msg, `[{"type":"text","text":"Follow-up"},`+codexAttachmentItems+"]")
		} else if len(request.Input) != 1 {
			s.t.Fatalf("bad plain text steer: %s", msg.Params)
		}
		if request.Input[0].Text == "stale" {
			s.send(rpcMessage{ID: msg.ID, Error: &rpcError{Code: -32600, Message: "expected turn id does not match active turn id"}})
			return
		}
		s.reply(msg.ID, map[string]string{"turnId": s.active})
		if request.Input[0].Text == "finish" {
			s.finish("completed")
		}
	case "turn/interrupt":
		var p struct{ ThreadID, TurnID string }
		if json.Unmarshal(msg.Params, &p) != nil || p.ThreadID != "root" || s.active == "" || p.TurnID != s.active {
			s.t.Fatalf("bad interrupt parameters: %s", msg.Params)
		}
		if s.scenario == "interrupt-rejected" {
			s.send(rpcMessage{ID: msg.ID, Error: &rpcError{Code: -32000, Message: "interrupt rejected"}})
			return
		}
		s.reply(msg.ID, struct{}{})
		if s.scenario != "interrupt-timeout" {
			s.finish("interrupted")
		}
	case "account/read":
		switch s.scenario {
		case "account-rpc-error":
			s.send(rpcMessage{ID: msg.ID, Error: &rpcError{Code: -32603, Message: "raw-secret unavailable"}})
		case "offline":
			s.send(rpcMessage{ID: msg.ID, Error: &rpcError{Code: -32603, Message: "raw-secret account error"}})
		case "unauthenticated":
			s.reply(msg.ID, json.RawMessage(`{"account":null,"requiresOpenaiAuth":true}`))
		case "quota-object":
			s.reply(msg.ID, json.RawMessage(`{"account":{"type":"chatgpt"},"rateLimits":{"primary":{"usedPercent":0,"resetsAt":1780000000,"windowDurationMins":300},"secondary":{"usedPercent":97.5,"resetsAt":1780600000,"windowDurationMins":10080}}}`))
		case "quota-array":
			s.reply(msg.ID, json.RawMessage(`{"requiresOpenaiAuth":false,"quotaWindows":[null,{"usedPercent":"invalid"},{"windowId":"weekly","label":"Weekly","remaining":10,"limit":20,"unit":"requests","usedPercent":50,"resetsAt":"2026-06-01T00:00:00Z"}]}`))
		default:
			s.reply(msg.ID, map[string]any{"account": map[string]string{"type": "chatgpt", "email": "fake@example.invalid"}, "requiresOpenaiAuth": true})
		}
	case "account/rateLimits/read":
		switch s.scenario {
		case "account-rpc-error":
			s.reply(msg.ID, struct{}{})
		case "quota-unresponsive":
			return
		case "quota-rpc", "models-unresponsive":
			s.reply(msg.ID, json.RawMessage(`{"rateLimits":{"limitId":"codex","primary":{"usedPercent":15,"windowDurationMins":300,"resetsAt":1780000000},"secondary":null},"rateLimitsByLimitId":null}`))
		case "quota-rpc-buckets":
			s.reply(msg.ID, json.RawMessage(`{"rateLimits":{"limitId":"codex","primary":{"usedPercent":15}},"rateLimitsByLimitId":{"extra":{"limitId":"extra","primary":{"usedPercent":30},"secondary":null},"codex":{"limitId":"codex","primary":{"usedPercent":15},"secondary":{"usedPercent":0,"windowDurationMins":10080}}}}`))
		case "online", "configured-default":
			s.send(rpcMessage{ID: msg.ID, Error: &rpcError{Code: -32601, Message: "raw-secret unavailable"}})
		default:
			s.t.Fatalf("unexpected quota request for %s", s.scenario)
		}
	case "config/read":
		config := map[string]any{}
		if strings.HasPrefix(s.scenario, "mcp-") {
			servers := map[string]any{}
			if s.scenario == "mcp-collision" {
				servers["fixture"] = map[string]string{"url": "http://127.0.0.1:6789/mcp"}
			}
			config["mcp_servers"] = servers
		}
		if s.scenario == "configured-default" {
			config["model"] = "second"
			config["model_context_window"] = 23456
		}
		s.reply(msg.ID, map[string]any{"config": config})
	case "mcpServerStatus/list":
		if s.scenario == "mcp-collision" || s.scenario == "mcp-restricted" {
			s.t.Fatal("an ineligible registration was queried")
		}
		var params struct{ ThreadID, ServerName string }
		if json.Unmarshal(msg.Params, &params) != nil || params.ThreadID != "root" || params.ServerName != "fixture" {
			s.t.Fatalf("bad MCP status params: %s", msg.Params)
		}
		entry := map[string]any{"name": "fixture", "environmentId": nil, "pluginId": nil, "httpOrigin": "http://127.0.0.1:1234"}
		switch s.scenario {
		case "mcp-unscoped":
			delete(entry, "environmentId")
		case "mcp-other-environment":
			entry["environmentId"] = "other"
		case "mcp-plugin":
			entry["pluginId"] = "fixture-plugin"
		case "mcp-other-origin":
			entry["httpOrigin"] = "http://127.0.0.1:4321"
		}
		s.reply(msg.ID, map[string]any{"data": []any{entry}})
	case "model/list":
		if s.scenario == "models-unresponsive" {
			return
		}
		if s.scenario == "offline" {
			s.send(rpcMessage{ID: msg.ID, Error: &rpcError{Code: -32603, Message: "offline"}})
			return
		}
		var p struct{ Cursor string }
		if json.Unmarshal(msg.Params, &p) != nil {
			s.t.Fatal("bad model/list")
		}
		if p.Cursor == "" {
			s.reply(msg.ID, map[string]any{"data": []any{map[string]any{
				"id": "model", "model": "model", "displayName": "Model", "isDefault": true, "maxContextTokens": 12345,
				"supportedReasoningEfforts": []any{map[string]string{"reasoningEffort": "high"}},
			}}, "nextCursor": "two"})
		} else {
			if p.Cursor != "two" {
				s.t.Fatalf("unexpected models cursor %q", p.Cursor)
			}
			s.reply(msg.ID, map[string]any{"data": []any{map[string]string{"id": "second"}}})
		}
	default:
		s.t.Fatalf("unexpected request: %+v", msg)
	}
}

func (s *fakeServer) open(msg rpcMessage) {
	var p threadParams
	if err := json.Unmarshal(msg.Params, &p); err != nil {
		s.t.Fatal(err)
	}
	if want := os.Getenv("AGENTD_TEST_CODEX_REVIEWER"); want != "" && p.ApprovalsReviewer != want {
		s.t.Fatalf("expected reviewer %q, got %q", want, p.ApprovalsReviewer)
	}
	if strings.HasPrefix(s.scenario, "provider") {
		checkCodexProvider(s.t, p)
		if s.scenario == "provider-rejected" {
			s.send(rpcMessage{ID: msg.ID, Error: &rpcError{Code: -32600, Message: "fixture open rejected"}})
			return
		}
	}
	if s.scenario == "resume" || s.scenario == "resume-rejected" {
		if msg.Method != "thread/resume" || p.ThreadID != "previous" || !p.ExcludeTurns {
			s.t.Fatalf("bad resume request: %s", msg.Params)
		}
		if s.scenario == "resume-rejected" {
			s.send(rpcMessage{ID: msg.ID, Error: &rpcError{Code: -32600, Message: "thread could not be resumed"}})
			return
		}
	} else if msg.Method != "thread/start" || p.ThreadID != "" {
		s.t.Fatalf("bad thread/start request: %s", msg.Params)
	}
	if s.scenario == "stream" {
		cwd, err := os.Getwd()
		if err != nil || p.Model != "fake-model" || p.BaseInstructions != "test instructions" {
			s.t.Fatalf("bad start options: %s", msg.Params)
		}
		info1, err1 := os.Stat(cwd)
		info2, err2 := os.Stat(p.Cwd)
		if err1 != nil || err2 != nil || !os.SameFile(info1, info2) {
			s.t.Fatalf("unexpected cwd: process=%q thread=%q", cwd, p.Cwd)
		}
		var mcp map[string]mcpConfig
		if json.Unmarshal(p.Config["mcp_servers"], &mcp) != nil ||
			mcp["remote"].URL != "http://127.0.0.1:4321/mcp" ||
			!slices.Equal(mcp["remote"].EnabledTools, []string{"read"}) ||
			os.Getenv(mcp["remote"].BearerTokenEnv) != "test-bearer" ||
			mcp["local"].Command != "mcp-example" ||
			!slices.Equal(mcp["local"].Args, []string{"argument with spaces"}) ||
			mcp["local"].Env["SERVICE_SECRET"] != "test-mcp-env" ||
			os.Getenv("MODEL_CREDENTIAL") != "test-run-key" {
			s.t.Fatalf("bad MCP configuration or subprocess environment")
		}
	}
	if s.scenario == "host" && p.ApprovalPolicy != "on-request" {
		s.t.Fatalf("host approval policy: %q", p.ApprovalPolicy)
	}
	id := "root"
	if s.scenario == "resume" {
		id = p.ThreadID
	}
	reviewer := p.ApprovalsReviewer
	switch s.scenario {
	case "reviewer-mismatch":
		reviewer = "auto_review"
	case "reviewer-missing":
		reviewer = ""
	}
	reply := map[string]any{"thread": map[string]string{"id": id}, "approvalsReviewer": reviewer}
	if strings.HasPrefix(s.scenario, "sandbox-") {
		if p.Sandbox != "workspace-write" || p.ApprovalPolicy != "never" || p.Config["sandbox_workspace_write"] == nil {
			s.t.Fatalf("incorrect workspace parameters")
		}
		policy := map[string]any{"type": "workspaceWrite", "excludeSlashTmp": true, "excludeTmpdirEnvVar": true}
		reply["cwd"], reply["approvalPolicy"], reply["sandbox"] = p.Cwd, "never", policy
		switch s.scenario {
		case "sandbox-missing":
			delete(reply, "sandbox")
		case "sandbox-readonly":
			policy["type"] = "readOnly"
		case "sandbox-unbounded":
			policy["type"] = "dangerFullAccess"
		case "sandbox-mismatch":
			reply["cwd"] = "/wrong"
		case "sandbox-approval":
			reply["approvalPolicy"] = "on-request"
		case "sandbox-root":
			policy["writableRoots"] = []string{"/other"}
		}
	}
	s.reply(msg.ID, reply)
	s.notify("thread/started", map[string]any{"thread": map[string]string{"id": id}})
	if s.scenario == "closed" {
		s.notify("thread/closed", map[string]string{"threadId": id})
	}
}

func (s *fakeServer) start(msg rpcMessage) {
	var p struct {
		ThreadID    string
		Input       []struct{ Type, Text string }
		Effort      string
		ServiceTier string
	}
	if err := json.Unmarshal(msg.Params, &p); err != nil || p.ThreadID != "root" ||
		len(p.Input) == 0 || s.active != "" {
		s.t.Fatalf("bad turn/start request: %s", msg.Params)
	}
	if s.scenario == "multimodal" {
		s.expectTurnInput(msg, "["+codexAttachmentItems+"]")
	} else {
		if len(p.Input) != 1 || p.Input[0].Type != "text" || p.Input[0].Text == "withdraw-me" {
			s.t.Fatalf("bad plain text turn: %s", msg.Params)
		}
		text, err := json.Marshal(p.Input[0].Text)
		if err != nil {
			s.t.Fatal(err)
		}
		s.expectTurnInput(msg, `[{"type":"text","text":`+string(text)+"}]")
	}
	s.turns++
	s.active = fmt.Sprintf("turn-%d", s.turns)
	turn := map[string]string{"id": s.active, "status": "inProgress"}
	s.notify("turn/started", map[string]any{"threadId": "root", "turn": turn})
	if s.scenario == "stream" {
		if p.ServiceTier != "priority" || p.Effort != "high" || p.Input[0].Text != "initial" {
			s.t.Fatalf("bad initial prompt or effort: %s", msg.Params)
		}
		s.stream()
		// Completion before the RPC reply must not revive this turn.
		s.finish("completed")
	}
	s.reply(msg.ID, map[string]any{"turn": turn})
	switch s.scenario {
	case "crash":
		os.Exit(17)
	case "nested":
		s.nested()
	case "host", "unattended":
		s.interact()
	case "approval-interrupt":
		id := json.RawMessage(fmt.Sprintf(`"approval-%d"`, s.turns))
		s.request(id, "item/commandExecution/requestApproval", map[string]string{
			"threadId": "root", "turnId": s.active, "itemId": "fixture",
		})
		if s.turns == 1 {
			// Return to the request loop so the client can interrupt the pending turn.
			return
		}
		s.notify("serverRequest/resolved", map[string]string{"threadId": "root", "requestId": "approval-1"})
		answer := s.expect("")
		var result struct{ Decision string }
		if string(answer.ID) != string(id) || json.Unmarshal(answer.Result, &result) != nil || result.Decision != "decline" {
			s.t.Fatalf("unexpected approval reply on replacement turn: %+v", answer)
		}
		s.finish("completed")
	case "oversized":
		s.delta("item/reasoning/textDelta", "root", s.active, "large", strings.Repeat("x", maxNativeBytes+17))
		s.delta("item/agentMessage/delta", "root", s.active, "big", strings.Repeat("x", maxWireBytes+17))
		s.delta("item/agentMessage/delta", "root", s.active, "small", "next frame")
		s.finish("completed")
	}
}

func (s *fakeServer) stream() {
	s.delta("item/agentMessage/delta", "root", s.active, "assistant", "hello")
	s.delta("item/reasoning/summaryTextDelta", "root", s.active, "reasoning", "thinking")
	s.notify("item/started", map[string]any{"threadId": "root", "turnId": s.active,
		"item": map[string]string{"id": "command", "type": "commandExecution", "command": "git status"}})
	s.delta("item/commandExecution/outputDelta", "root", s.active, "command", "clean")
	s.notify("item/completed", map[string]any{"threadId": "root", "turnId": s.active,
		"item": map[string]any{"id": "command", "type": "commandExecution", "exitCode": 0, "aggregatedOutput": "clean"}})
	s.notify("thread/tokenUsage/updated", map[string]any{"threadId": "root", "turnId": s.active,
		"tokenUsage": map[string]any{"total": map[string]int{"inputTokens": 9, "outputTokens": 4, "cachedInputTokens": 2, "cacheWriteInputTokens": 1}}})
}

func (s *fakeServer) nested() {
	s.notify("thread/started", map[string]any{"thread": map[string]any{
		"id": "child", "source": map[string]any{"subAgent": map[string]any{"thread_spawn": map[string]any{
			"parent_thread_id": "root", "depth": 1, "agent_path": "/child",
		}}},
	}})
	s.notify("item/completed", map[string]any{"threadId": "child", "turnId": "child-turn", "item": map[string]any{
		"id": "spawn-tool", "type": "collabAgentToolCall", "tool": "spawnAgent", "senderThreadId": "child", "receiverThreadIds": []string{"grandchild"},
	}})
	s.delta("item/agentMessage/delta", "grandchild", "grandchild-turn", "a", "nested text")
	s.notify("turn/completed", map[string]any{"threadId": "child", "turn": map[string]string{"id": "child-turn", "status": "completed"}})
}

func (s *fakeServer) interact() {
	approvalID := json.RawMessage(`"approval-1"`)
	s.request(approvalID, "item/commandExecution/requestApproval", map[string]string{
		"threadId": "root", "turnId": s.active, "itemId": "command", "command": "git status", "reason": "Check status",
	})
	decision := "decline"
	if s.scenario == "host" {
		decision = "accept"
	}
	approval := s.expect("")
	var result struct{ Decision string }
	if string(approval.ID) != string(approvalID) || json.Unmarshal(approval.Result, &result) != nil || result.Decision != decision {
		s.t.Fatalf("bad approval reply: %+v", approval)
	}
	s.notify("serverRequest/resolved", map[string]any{"requestId": approvalID, "threadId": "root"})
	questionID := json.RawMessage("71")
	s.request(questionID, "item/tool/requestUserInput", map[string]any{"threadId": "root", "turnId": s.active, "itemId": "ask",
		"isBlocking": true, "questions": []any{
			map[string]any{"id": "first", "question": "Pick an option", "options": []any{map[string]string{"label": "one"}}},
			map[string]any{"id": "second", "question": "Supply a value", "isOther": true, "isSecret": true},
		},
	})
	question := s.expect("")
	var answer struct{ Answers map[string]questionAnswer }
	if string(question.ID) != string(questionID) || json.Unmarshal(question.Result, &answer) != nil {
		s.t.Fatalf("bad question reply: %+v", question)
	}
	if s.scenario == "host" && (!slices.Equal(answer.Answers["first"].Answers, []string{"one"}) ||
		!slices.Equal(answer.Answers["second"].Answers, []string{"test-answer-secret"})) {
		s.t.Fatalf("unexpected question answers")
	}
	if s.scenario == "unattended" && len(answer.Answers) != 0 {
		s.t.Fatalf("unattended request received an answer")
	}
	unsupportedID := json.RawMessage("72")
	s.request(unsupportedID, "item/tool/call", map[string]string{"threadId": "root", "turnId": s.active})
	unsupported := s.expect("")
	if string(unsupported.ID) != string(unsupportedID) || unsupported.Error == nil || unsupported.Error.Code != -32601 {
		s.t.Fatalf("unsupported native request was not rejected")
	}
	s.finish("completed")
}

func (s *fakeServer) finish(status string) {
	s.notify("turn/completed", map[string]any{"threadId": "root", "turn": map[string]string{"id": s.active, "status": status}})
	s.active = ""
}

func (s *fakeServer) delta(method, threadID, turnID, itemID, delta string) {
	s.notify(method, map[string]string{"threadId": threadID, "turnId": turnID, "itemId": itemID, "delta": delta})
}

func (s *fakeServer) send(frame rpcMessage) {
	s.t.Helper()
	// Keep method and id in the small envelope prefix, as Codex does.
	if err := s.out.Encode(struct {
		Method string          `json:"method,omitempty"`
		ID     json.RawMessage `json:"id,omitempty"`
		Params json.RawMessage `json:"params,omitempty"`
		Result json.RawMessage `json:"result,omitempty"`
		Error  *rpcError       `json:"error,omitempty"`
	}{frame.Method, frame.ID, frame.Params, frame.Result, frame.Error}); err != nil {
		s.t.Fatal(err)
	}
}

func (s *fakeServer) request(id json.RawMessage, method string, params any) {
	data, err := json.Marshal(params)
	if err != nil {
		s.t.Fatal(err)
	}
	s.send(rpcMessage{ID: id, Method: method, Params: data})
}

func (s *fakeServer) notify(method string, params any) { s.request(nil, method, params) }

func (s *fakeServer) reply(id json.RawMessage, result any) {
	data, err := json.Marshal(result)
	if err != nil {
		s.t.Fatal(err)
	}
	s.send(rpcMessage{ID: id, Result: data})
}
