package acp

import (
	"context"
	"encoding/json"
	"errors"

	acpsdk "github.com/coder/acp-go-sdk"
)

// sessionConn uses the SDK transport so startup responses can retain the
// legacy models field, which is absent from the SDK's generated response types.
type sessionConn struct{ *acpsdk.Connection }

func callSession[T any](ctx context.Context, conn sessionConn, method string, params any) (T, error) {
	result, err := acpsdk.SendRequest[T](conn.Connection, ctx, method, params)
	// The SDK can return a JSON-RPC cancellation error in place of ctx.Err().
	if err != nil && ctx.Err() != nil {
		return result, ctx.Err()
	}
	return result, err
}

func (c sessionConn) Initialize(ctx context.Context, params acpsdk.InitializeRequest) (acpsdk.InitializeResponse, error) {
	return callSession[acpsdk.InitializeResponse](ctx, c, acpsdk.AgentMethodInitialize, params)
}

func (c sessionConn) ListSessions(ctx context.Context, params acpsdk.ListSessionsRequest) (acpsdk.ListSessionsResponse, error) {
	return callSession[acpsdk.ListSessionsResponse](ctx, c, acpsdk.AgentMethodSessionList, params)
}

func (c sessionConn) SetSessionConfigOption(ctx context.Context, params acpsdk.SetSessionConfigOptionRequest) (acpsdk.SetSessionConfigOptionResponse, error) {
	return callSession[acpsdk.SetSessionConfigOptionResponse](ctx, c, acpsdk.AgentMethodSessionSetConfigOption, params)
}

func (c sessionConn) Prompt(ctx context.Context, params acpsdk.PromptRequest) (acpsdk.PromptResponse, error) {
	result, err := callSession[acpsdk.PromptResponse](ctx, c, acpsdk.AgentMethodSessionPrompt, params)
	if err != nil && ctx.Err() != nil {
		_ = c.Cancel(context.WithoutCancel(ctx), acpsdk.CancelNotification{SessionId: params.SessionId})
	}
	return result, err
}

func (c sessionConn) Cancel(ctx context.Context, params acpsdk.CancelNotification) error {
	return c.SendNotification(ctx, acpsdk.AgentMethodSessionCancel, params)
}

func (c sessionConn) CallExtension(ctx context.Context, method string, params any) (json.RawMessage, error) {
	return callSession[json.RawMessage](ctx, c, method, params)
}

func (c sessionConn) open(ctx context.Context, method string, params any) (sessionSetup, error) {
	raw, err := callSession[json.RawMessage](ctx, c, method, params)
	if err != nil {
		return sessionSetup{}, err
	}
	// Delegate config-option decoding to the SDK's lenient decoder.
	var result acpsdk.NewSessionResponse
	if err := json.Unmarshal(raw, &result); err != nil {
		return sessionSetup{}, errors.New("invalid ACP session setup response")
	}
	var legacy struct {
		Models *legacyModelState `json:"models"`
	}
	// A malformed legacy extension must not discard valid modern options.
	_ = json.Unmarshal(raw, &legacy)
	return sessionSetup{result.SessionId, result.ConfigOptions, legacy.Models}, nil
}

func (s *acpSession) handleClientRequest(ctx context.Context, method string, raw json.RawMessage) (any, *acpsdk.RequestError) {
	switch method {
	case acpsdk.ClientMethodSessionUpdate:
		return dispatchClient(ctx, raw, notificationHandler(s.SessionUpdate))
	case acpsdk.ClientMethodSessionRequestPermission:
		return dispatchClient(ctx, raw, s.RequestPermission)
	case acpsdk.ClientMethodElicitationCreate:
		return dispatchClient(ctx, raw, s.CreateElicitation)
	case acpsdk.ClientMethodElicitationComplete:
		return dispatchClient(ctx, raw, notificationHandler(s.CompleteElicitation))
	case acpsdk.ClientMethodFsReadTextFile, acpsdk.ClientMethodFsWriteTextFile,
		acpsdk.ClientMethodTerminalCreate, acpsdk.ClientMethodTerminalKill,
		acpsdk.ClientMethodTerminalOutput, acpsdk.ClientMethodTerminalRelease,
		acpsdk.ClientMethodTerminalWaitForExit:
		return nil, acpsdk.NewInternalError("ACP client filesystem and terminal access is disabled by host policy")
	default:
		return nil, acpsdk.NewMethodNotFound(method)
	}
}

func notificationHandler[P any](f func(context.Context, P) error) func(context.Context, P) (any, error) {
	return func(ctx context.Context, params P) (any, error) { return nil, f(ctx, params) }
}

func dispatchClient[P any, V interface {
	*P
	Validate() error
}, R any](ctx context.Context, raw json.RawMessage, f func(context.Context, P) (R, error)) (any, *acpsdk.RequestError) {
	var params P
	if json.Unmarshal(raw, &params) != nil || V(&params).Validate() != nil {
		return nil, acpsdk.NewInvalidParams("invalid ACP client request")
	}
	result, err := f(ctx, params)
	if err == nil {
		return result, nil
	}
	var rpcErr *acpsdk.RequestError
	if errors.As(err, &rpcErr) {
		return nil, rpcErr
	}
	if errors.Is(err, context.Canceled) {
		return nil, acpsdk.NewRequestError(-32800, "ACP client request cancelled", nil)
	}
	return nil, acpsdk.NewInternalError("ACP client could not handle request")
}
