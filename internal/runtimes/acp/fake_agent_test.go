package acp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	acpsdk "github.com/coder/acp-go-sdk"
)

const fakeAgentEnv = "AGENTD_TEST_ACP_FAKE"

type fakeAgent struct {
	acpsdk.Agent
	scenario string
	ready    chan struct{}
	conn     *acpsdk.AgentSideConnection
	mu       sync.Mutex
	release  chan struct{}
}

func (a *fakeAgent) Initialize(_ context.Context, params acpsdk.InitializeRequest) (acpsdk.InitializeResponse, error) {
	if params.ProtocolVersion != acpsdk.ProtocolVersionNumber {
		return acpsdk.InitializeResponse{}, errors.New("unexpected ACP version")
	}
	wantForm := a.scenario == "host"
	hasForm := params.ClientCapabilities.Elicitation != nil && params.ClientCapabilities.Elicitation.Form != nil
	if hasForm != wantForm {
		return acpsdk.InitializeResponse{}, fmt.Errorf("form capability = %v, want %v", hasForm, wantForm)
	}
	var result acpsdk.InitializeResponse
	result.ProtocolVersion = acpsdk.ProtocolVersionNumber
	result.AgentCapabilities.McpCapabilities.Http = strings.HasPrefix(a.scenario, "mcp")
	switch a.scenario {
	case "sessions", "session-methods-not-found", "cross-directory-sessions":
		result.AgentCapabilities.SessionCapabilities.Fork = &acpsdk.SessionForkCapabilities{}
		result.AgentCapabilities.SessionCapabilities.List = &acpsdk.SessionListCapabilities{}
		result.AgentCapabilities.PromptCapabilities.Image = true
	case "multimodal":
		result.AgentCapabilities.PromptCapabilities.Image = true
	case "steer", "steer-idle", "stale-steer":
		result.Meta = acpsdk.Meta{"steering": json.RawMessage(`{"supported":true}`)}
	case "slow-resume", "delayed-valid-resume", "mcp-resume":
		result.AgentCapabilities.SessionCapabilities.Resume = &acpsdk.SessionResumeCapabilities{}
	case "mcp-fallback", "mcp-resume-rejected", "resume-cold-miss", "resume-generic-error":
		result.AgentCapabilities.SessionCapabilities.Resume = &acpsdk.SessionResumeCapabilities{}
		result.AgentCapabilities.LoadSession = true
	case "mcp-load", "gemini-list":
		result.AgentCapabilities.LoadSession = true
	case "gemini-list-method-missing":
		result.AgentCapabilities.LoadSession = true
		result.AgentCapabilities.SessionCapabilities.List = &acpsdk.SessionListCapabilities{}
	case "invalid-protocol":
		result.ProtocolVersion = 2
	}
	return result, nil
}

func (a *fakeAgent) NewSession(_ context.Context, params acpsdk.NewSessionRequest) (acpsdk.NewSessionResponse, error) {
	if !filepath.IsAbs(params.Cwd) {
		return acpsdk.NewSessionResponse{}, fmt.Errorf("cwd is not absolute: %q", params.Cwd)
	}
	if strings.HasPrefix(a.scenario, "provider") {
		if err := checkOpenCodeProvider(params.Cwd); err != nil {
			return acpsdk.NewSessionResponse{}, acpsdk.NewInvalidParams(err.Error())
		}
	}
	if a.scenario == "auth-required" {
		return acpsdk.NewSessionResponse{}, acpsdk.NewAuthRequired("fixture-token-should-never-escape")
	}
	if err := a.checkMCP(params.McpServers); err != nil {
		return acpsdk.NewSessionResponse{}, err
	}
	resp := acpsdk.NewSessionResponse{SessionId: "root"}
	if strings.HasPrefix(a.scenario, "model-composite") {
		resp.ConfigOptions = append(modelOptions("default"), dshEffortOptions("low")...)
	}
	if a.scenario == "model-selected" || a.scenario == "model-rejected" {
		resp.ConfigOptions = modelOptions("default")
	}
	if a.scenario == "env-filter" {
		for key, want := range map[string]string{
			"AGENTD_TEST_ALLOW": "explicit", "AGENTD_TEST_DENY": "", "PATH": os.Getenv("AGENTD_TEST_PATH"),
			"LC_AGENTD_TEST": "locale", "XDG_AGENTD_TEST": "xdg", "AGENTD_TEST_WORKSPACE": "workspace",
			"OPENAI_API_KEY": "provider-key", "AGENTD_RUN_TOKEN": "scoped-token",
		} {
			if os.Getenv(key) != want {
				return acpsdk.NewSessionResponse{}, fmt.Errorf("incorrect child environment for %s", key)
			}
		}
	}
	return resp, nil
}

func (a *fakeAgent) ResumeSession(ctx context.Context, params acpsdk.ResumeSessionRequest) (acpsdk.ResumeSessionResponse, error) {
	switch a.scenario {
	case "delayed-valid-resume":
		timer := time.NewTimer(5200 * time.Millisecond)
		defer timer.Stop()
		select {
		case <-timer.C:
			return acpsdk.ResumeSessionResponse{}, nil
		case <-ctx.Done():
			return acpsdk.ResumeSessionResponse{}, ctx.Err()
		}
	case "slow-resume":
		<-ctx.Done()
		return acpsdk.ResumeSessionResponse{}, ctx.Err()
	case "resume-cold-miss":
		return acpsdk.ResumeSessionResponse{}, acpsdk.NewRequestError(-32603,
			"Failed to read session "+string(params.SessionId)+"; retry, or load it with session/load", nil)
	case "resume-generic-error":
		return acpsdk.ResumeSessionResponse{}, acpsdk.NewInternalError(nil)
	case "mcp-fallback":
		return acpsdk.ResumeSessionResponse{}, acpsdk.NewMethodNotFound("session/resume")
	case "mcp-resume-rejected":
		return acpsdk.ResumeSessionResponse{}, acpsdk.NewInvalidParams("resume refused for test-mcp-token")
	case "mcp-resume":
		if err := a.checkMCP(params.McpServers); err != nil {
			return acpsdk.ResumeSessionResponse{}, err
		}
		return acpsdk.ResumeSessionResponse{ConfigOptions: dshEffortOptions("high")},
			a.update(ctx, params.SessionId, acpsdk.UpdateAgentMessageText("resumed:"+string(params.SessionId)), nil)
	default:
		return acpsdk.ResumeSessionResponse{}, errors.New("unexpected session/resume")
	}
}

func (a *fakeAgent) LoadSession(ctx context.Context, params acpsdk.LoadSessionRequest) (acpsdk.LoadSessionResponse, error) {
	if a.scenario == "resume-cold-miss" {
		return acpsdk.LoadSessionResponse{}, acpsdk.NewRequestError(-32002, "Session not found", nil)
	}
	if a.scenario != "mcp-load" && a.scenario != "mcp-fallback" {
		return acpsdk.LoadSessionResponse{}, errors.New("unexpected session/load")
	}
	if err := a.checkMCP(params.McpServers); err != nil {
		return acpsdk.LoadSessionResponse{}, err
	}
	for i := range 150 {
		if err := a.update(ctx, params.SessionId, acpsdk.UpdateAgentMessageText(fmt.Sprintf("replay:%d", i)), nil); err != nil {
			return acpsdk.LoadSessionResponse{}, err
		}
	}
	return acpsdk.LoadSessionResponse{}, nil
}

func (a *fakeAgent) checkMCP(servers []acpsdk.McpServer) error {
	if !strings.HasPrefix(a.scenario, "mcp") {
		if len(servers) != 0 {
			return errors.New("unexpected MCP configuration")
		}
		return nil
	}
	if len(servers) != 2 || servers[0].Http == nil || servers[1].Stdio == nil {
		return errors.New("expected HTTP and stdio MCP servers")
	}
	http, stdio := servers[0].Http, servers[1].Stdio
	if http.Name != "http-tools" || http.Url != "https://example.invalid/mcp" || len(http.Headers) != 1 ||
		http.Headers[0].Name != "Authorization" || http.Headers[0].Value != "Bearer test-mcp-token" {
		return errors.New("wrong HTTP MCP configuration")
	}
	if stdio.Name != "stdio-tools" || stdio.Command != "/tools/test-mcp" || len(stdio.Args) != 1 || stdio.Args[0] != "--stdio" ||
		len(stdio.Env) != 1 || stdio.Env[0].Name != "LOG_LEVEL" || stdio.Env[0].Value != "warn" {
		return errors.New("wrong stdio MCP configuration")
	}
	return nil
}

func (a *fakeAgent) update(ctx context.Context, id acpsdk.SessionId, update acpsdk.SessionUpdate, meta acpsdk.Meta) error {
	<-a.ready
	return a.conn.SessionUpdate(ctx, acpsdk.SessionNotification{SessionId: id, Update: update, Meta: meta})
}

func (a *fakeAgent) Prompt(ctx context.Context, params acpsdk.PromptRequest) (acpsdk.PromptResponse, error) {
	if strings.HasPrefix(a.scenario, "provider") {
		if len(params.Prompt) != 2 || params.Prompt[0].Text == nil ||
			params.Prompt[0].Text.Text != os.Getenv("AGENTD_TEST_ACP_INSTRUCTIONS") ||
			params.Prompt[1].Text == nil || params.Prompt[1].Text.Text != "first" {
			return acpsdk.PromptResponse{}, acpsdk.NewInvalidParams("incorrect opening instructions or prompt")
		}
		return acpsdk.PromptResponse{StopReason: acpsdk.StopReasonEndTurn}, nil
	}
	if a.scenario == "multimodal" {
		raw, err := json.Marshal(params.Prompt)
		if err != nil {
			return acpsdk.PromptResponse{}, err
		}
		err = a.update(ctx, params.SessionId, acpsdk.UpdateAgentMessageText(string(raw)), nil)
		return acpsdk.PromptResponse{StopReason: acpsdk.StopReasonEndTurn}, err
	}
	if len(params.Prompt) != 1 || params.Prompt[0].Text == nil {
		return acpsdk.PromptResponse{}, errors.New("expected text prompt")
	}
	text := params.Prompt[0].Text.Text
	if text == "crash" {
		_ = a.update(ctx, params.SessionId, acpsdk.UpdateAgentMessageText("last frame before crash"), nil)
		os.Exit(27)
	}

	a.mu.Lock()
	if a.release != nil {
		a.mu.Unlock()
		return acpsdk.PromptResponse{}, errors.New("overlapping prompts")
	}
	release := make(chan struct{})
	a.release = release
	a.mu.Unlock()
	defer func() {
		a.mu.Lock()
		a.release = nil
		a.mu.Unlock()
	}()

	if err := a.update(context.WithoutCancel(ctx), params.SessionId, acpsdk.UpdateAgentMessageText("prompt:"+text), nil); err != nil {
		return acpsdk.PromptResponse{}, err
	}
	switch text {
	case "records":
		if err := a.recordUpdates(ctx, params.SessionId); err != nil {
			return acpsdk.PromptResponse{}, err
		}
	case "hold":
		select {
		case <-release:
		case <-ctx.Done():
			if err := a.update(context.WithoutCancel(ctx), params.SessionId, acpsdk.UpdateAgentMessageText("cancel-complete"), nil); err != nil {
				return acpsdk.PromptResponse{}, err
			}
			return acpsdk.PromptResponse{StopReason: acpsdk.StopReasonCancelled}, nil
		}
	case "ignore-cancel":
		<-release
	case "interaction":
		if err := a.interaction(ctx, params.SessionId); err != nil {
			return acpsdk.PromptResponse{}, err
		}
	}
	return acpsdk.PromptResponse{StopReason: acpsdk.StopReasonEndTurn}, nil
}

func (a *fakeAgent) recordUpdates(ctx context.Context, id acpsdk.SessionId) error {
	const taskID = "call-task"
	start := acpsdk.StartToolCall(taskID, "Delegate", acpsdk.WithStartName("task"), acpsdk.WithStartRawInput(map[string]string{"description": "look up a symbol"}))
	result := acpsdk.UpdateToolCall(taskID, acpsdk.WithUpdateRawOutput(json.RawMessage(`{"metadata":{"sessionId":"child"},"text":"done"}`)))
	complete := acpsdk.UpdateToolCall(taskID, acpsdk.WithUpdateStatus(acpsdk.ToolCallStatusCompleted))
	fail := acpsdk.UpdateToolCall("child:call-failed", acpsdk.WithUpdateStatus(acpsdk.ToolCallStatusFailed),
		acpsdk.WithUpdateRawOutput(json.RawMessage(`{"error":"bad command"}`)))
	fail.ToolCallUpdate.Meta = acpsdk.PatchSet(acpsdk.Meta{
		openCodeChildSessionKey: json.RawMessage(`{"id":"child","parentID":"root","depth":1}`),
	})
	childText := acpsdk.UpdateAgentMessageText("child output")
	childText.AgentMessageChunk.Meta = acpsdk.Meta{
		openCodeChildSessionKey: json.RawMessage(`{"id":"child","parentID":"root","depth":1}`),
	}
	updates := []struct {
		id     acpsdk.SessionId
		update acpsdk.SessionUpdate
		meta   acpsdk.Meta
	}{
		{id, acpsdk.UpdateAgentThoughtText("reasoning"), nil},
		{id, start, nil},
		{id, result, nil},
		{id, complete, nil},
		{id, childText, nil},
		{id, fail, nil},
		{"grandchild", acpsdk.UpdateAgentMessageText("grandchild output"), acpsdk.Meta{
			"parentSessionId":  json.RawMessage(`"child"`),
			"parentToolCallId": json.RawMessage(`"call-child"`),
		}},
		{id, acpsdk.UpdateAgentMessageText("explicit path"), acpsdk.Meta{
			"sessionId": json.RawMessage(`"another-child"`),
			"agentPath": json.RawMessage(`["explicit-call"]`),
		}},
		{id, acpsdk.UpdateAgentMessageText(strings.Repeat("界", maxNativeFrameBytes/2)), nil},
	}
	for _, update := range updates {
		if err := a.update(ctx, update.id, update.update, update.meta); err != nil {
			return err
		}
	}
	return nil
}

func (a *fakeAgent) interaction(ctx context.Context, id acpsdk.SessionId) error {
	permission, err := a.conn.RequestPermission(ctx, acpsdk.RequestPermissionRequest{
		SessionId: id,
		ToolCall:  acpsdk.ToolCallUpdate{ToolCallId: "permission-tool", Title: acpsdk.PatchSet("Run the test tool?")},
		Options: []acpsdk.PermissionOption{
			{OptionId: "allow-once", Kind: acpsdk.PermissionOptionKindAllowOnce, Name: "Allow once"},
			{OptionId: "deny", Kind: acpsdk.PermissionOptionKindRejectOnce, Name: "Deny"},
		},
	})
	if err != nil {
		return err
	}
	if a.scenario == "host" {
		if permission.Outcome.Selected == nil || permission.Outcome.Selected.OptionId != "allow-once" {
			return errors.New("permission was not approved as expected")
		}
	} else if permission.Outcome.Cancelled == nil {
		return errors.New("unattended permission did not fail closed")
	}

	var form acpsdk.CreateElicitationRequest
	if err := json.Unmarshal([]byte(`{
		"mode":"form","sessionId":"root","message":"Which package manager?","requestedSchema":{
			"type":"object","properties":{"pm":{"type":"string","oneOf":[{"const":"bun","title":"Bun"},{"const":"npm","title":"npm"}]}},"required":["pm"]
		}
	}`), &form); err != nil {
		return err
	}
	form.Form.Session = &acpsdk.ElicitationSessionScope{SessionId: id}
	reply, err := a.conn.CreateElicitation(ctx, form)
	if err != nil {
		return err
	}
	if a.scenario == "host" {
		if reply.Accept == nil || value(reply.Accept.Content["pm"].String) != "bun" {
			return errors.New("form was not answered as expected")
		}
	} else if reply.Decline == nil {
		return errors.New("unattended form did not fail closed")
	}
	return nil
}

func (a *fakeAgent) Cancel(_ context.Context, _ acpsdk.CancelNotification) error {
	return nil // AgentSideConnection cancels the matching Prompt context.
}

func (a *fakeAgent) HandleExtensionMethod(ctx context.Context, method string, raw json.RawMessage) (any, error) {
	switch method {
	case "_test/release":
		a.mu.Lock()
		defer a.mu.Unlock()
		if a.release == nil {
			return nil, errors.New("no held prompt")
		}
		close(a.release)
		return struct{}{}, nil
	case steeringMethod:
		if a.scenario == "stale-steer" {
			return nil, acpsdk.NewMethodNotFound(method)
		}
		if a.scenario != "steer" && a.scenario != "steer-idle" {
			return nil, errors.New("unexpected steering call")
		}
		var request acpsdk.PromptRequest
		if err := json.Unmarshal(raw, &request); err != nil {
			return nil, err
		}
		if request.SessionId != "root" || len(request.Prompt) != 1 || request.Prompt[0].Text == nil ||
			string(request.Meta["steering"]) != `{"idleBehavior":"promptRequired"}` {
			return nil, errors.New("wrong steering request")
		}
		if a.scenario == "steer-idle" {
			return json.RawMessage(`{"outcome":"promptRequired","reason":"noRunningTurn"}`), nil
		}
		if err := a.update(ctx, request.SessionId, acpsdk.UpdateAgentMessageText("steered:"+request.Prompt[0].Text.Text), nil); err != nil {
			return nil, err
		}
		return json.RawMessage(`{"outcome":"injected"}`), nil
	default:
		return nil, acpsdk.NewMethodNotFound(method)
	}
}
