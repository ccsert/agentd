package acp

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	acpsdk "github.com/coder/acp-go-sdk"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var _ spi.SessionLister = (*Driver)(nil)

type sessionSetup struct {
	id      acpsdk.SessionId
	options []acpsdk.SessionConfigOption
	models  *legacyModelState
}

const resumeTimeout = 15 * time.Second

func openNativeSession(ctx context.Context, conn sessionConn, handle acpsdk.SessionId, cwd string, servers []acpsdk.McpServer, caps acpsdk.AgentCapabilities) (sessionSetup, error) {
	if handle == "" {
		result, err := conn.open(ctx, acpsdk.AgentMethodSessionNew, acpsdk.NewSessionRequest{Cwd: cwd, McpServers: servers})
		return result, sessionStartupError("create session", err)
	}

	restoreCtx, cancel := context.WithTimeout(ctx, resumeTimeout)
	defer cancel()
	if caps.SessionCapabilities.Resume != nil {
		result, err := conn.open(restoreCtx, acpsdk.AgentMethodSessionResume, acpsdk.ResumeSessionRequest{
			SessionId: handle, Cwd: cwd, McpServers: servers,
		})
		if err == nil || !caps.LoadSession || !resumeRequestsLoad(err, handle) {
			return restoredSession(restoreCtx, handle, result, err, "session/resume")
		}
	}
	if caps.LoadSession {
		result, err := conn.open(restoreCtx, acpsdk.AgentMethodSessionLoad, acpsdk.LoadSessionRequest{
			SessionId: handle, Cwd: cwd, McpServers: servers,
		})
		return restoredSession(restoreCtx, handle, result, err, "session/load")
	}
	return sessionSetup{}, &spi.StartupError{Code: agentdv1.FailureCode_FAILURE_CODE_RESUME_REJECTED,
		Message: "The ACP handshake did not advertise session/resume or session/load"}
}

func resumeRequestsLoad(err error, handle acpsdk.SessionId) bool {
	var rpc *acpsdk.RequestError
	if !errors.As(err, &rpc) {
		return false
	}
	// Some ACP agents only resume warm sessions. A cold read miss asks the
	// client to try the advertised load method before deciding the handle is stale.
	return rpc.Code == -32601 ||
		rpc.Code == -32603 && rpc.Message == "Failed to read session "+string(handle)+"; retry, or load it with session/load"
}

func forkNativeSession(ctx context.Context, conn sessionConn, handle acpsdk.SessionId, cwd string, servers []acpsdk.McpServer, supported bool) (sessionSetup, error) {
	if !supported {
		return sessionSetup{}, undeclaredCapability("session/fork")
	}
	result, err := conn.open(ctx, acpsdk.AgentMethodSessionFork, acpsdk.UnstableForkSessionRequest{
		SessionId: handle, Cwd: cwd, McpServers: servers,
	})
	if rpcErrorCode(err, -32601) {
		return sessionSetup{}, missingSessionMethod("session/fork")
	}
	if err != nil {
		return sessionSetup{}, sessionStartupError("fork session", err)
	}
	if result.id == handle {
		return sessionSetup{}, errors.New("ACP session/fork returned the source session ID")
	}
	return result, nil
}

func restoredSession(ctx context.Context, handle acpsdk.SessionId, result sessionSetup, err error, method string) (sessionSetup, error) {
	if rpcErrorCode(err, -32601) {
		return sessionSetup{}, missingSessionMethod(method)
	}
	if err != nil {
		return sessionSetup{}, sessionResumeError(ctx, err)
	}
	if result.id != "" && result.id != handle {
		return sessionSetup{}, &spi.StartupError{Code: agentdv1.FailureCode_FAILURE_CODE_RESUME_REJECTED,
			Message: "ACP returned a different native session handle"}
	}
	result.id = handle
	return result, nil
}

func sessionResumeError(ctx context.Context, err error) error {
	if errors.Is(ctx.Err(), context.Canceled) || errors.Is(err, context.Canceled) {
		return context.Canceled
	}
	if errors.Is(ctx.Err(), context.DeadlineExceeded) || errors.Is(err, context.DeadlineExceeded) {
		return &spi.StartupError{Code: agentdv1.FailureCode_FAILURE_CODE_TIMEOUT, Message: "ACP exceeded the native-session restore deadline"}
	}
	if rpcErrorCode(err, -32000) {
		return sessionStartupError("resume session", err)
	}
	const code = agentdv1.FailureCode_FAILURE_CODE_RESUME_REJECTED
	var rpc *acpsdk.RequestError
	if !errors.As(err, &rpc) || (rpc.Code != -32002 && rpc.Code != -32602) {
		return sessionStartupError("resume session", err)
	}
	return fmt.Errorf("%w: %w", &spi.StartupError{
		Code: code, Message: "ACP rejected the native session handle",
	}, safeRPCError(err))
}

func sessionStartupError(action string, err error) error {
	if err == nil {
		return nil
	}
	if rpcErrorCode(err, -32000) {
		return &spi.StartupError{Code: agentdv1.FailureCode_FAILURE_CODE_AUTH_EXPIRED,
			Message: "ACP authentication is required to " + action}
	}
	return fmt.Errorf("ACP could not %s: %w", action, safeRPCError(err))
}

func (d *Driver) ListSessions(ctx context.Context, workdir string, limit int, cursor string) ([]*agentdv1.RuntimeSessionInfo, string, error) {
	budget := 5 * time.Second
	if d.isGeminiPreset() {
		budget = 10 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()

	page, err := decodeSessionCursor(cursor)
	if err != nil {
		return nil, "", err
	}
	var params acpsdk.ListSessionsRequest
	if page.Cursor != "" {
		params.Cursor = &page.Cursor
	}
	if workdir != "" {
		cwd, err := d.sessionWorkdir(workdir)
		if err != nil {
			return nil, "", fmt.Errorf("resolve ACP workdir: %w", err)
		}
		params.Cwd = &cwd
	}
	path, err := exec.LookPath(d.spec.Executable)
	if err != nil {
		return nil, "", fmt.Errorf("find ACP executable: %w", err)
	}
	args, cleanup, err := d.dshInspectionArgs(ctx, path)
	defer cleanup()
	if err != nil {
		return nil, "", err
	}
	cmd := exec.CommandContext(ctx, path, args...)
	if d.isGeminiPreset() && params.Cwd != nil {
		cmd.Dir = *params.Cwd
	}
	cmd.Env = d.filterEnvironment(cmd.Environ())
	// The session supervisor terminates the process group on Close.
	cmd.Cancel = nil
	sess, _, err := startSession(cmd, "", false, "", nil)
	if err != nil {
		return nil, "", err
	}
	defer sess.Close(context.Background(), true)

	init, err := sess.conn.Initialize(ctx, "0.2.0", nil)
	if err != nil {
		return nil, "", fmt.Errorf("ACP initialize: %w", safeRPCError(err))
	}
	if page.GeminiAfter != "" || init.AgentCapabilities.SessionCapabilities.List == nil {
		if d.hasNativeSessionList(init) {
			return d.listGeminiSessions(ctx, path, params.Cwd, limit, page)
		}
		return nil, "", undeclaredCapability("session/list")
	}
	result, err := sess.conn.ListSessions(ctx, params)
	if rpcErrorCode(err, -32601) {
		if d.hasNativeSessionList(init) && cursor == "" {
			return d.listGeminiSessions(ctx, path, params.Cwd, limit, page)
		}
		return nil, "", missingSessionMethod("session/list")
	}
	if err != nil {
		return nil, "", fmt.Errorf("ACP list sessions: %w", safeRPCError(err))
	}
	if page.Offset > len(result.Sessions) {
		return nil, "", errors.New("ACP session list cursor no longer matches the native page")
	}
	var sessions []*agentdv1.RuntimeSessionInfo
	var next sessionListCursor
	if result.NextCursor != nil {
		next.Cursor = *result.NextCursor
	}
	var cwd string
	if params.Cwd != nil {
		cwd = canonicalSessionDir(*params.Cwd)
	}
	for i, item := range result.Sessions[page.Offset:] {
		if cwd != "" && (!filepath.IsAbs(item.Cwd) || canonicalSessionDir(item.Cwd) != cwd) {
			continue
		}
		if limit > 0 && len(sessions) == limit {
			// Offset counts native rows, including rows filtered out locally.
			next = sessionListCursor{Cursor: page.Cursor, Offset: page.Offset + i}
			break
		}
		info := &agentdv1.RuntimeSessionInfo{
			RuntimeId: d.ID(), NativeSessionHandle: string(item.SessionId), Workdir: item.Cwd,
		}
		if item.Title != nil {
			info.Title = *item.Title
		}
		if item.UpdatedAt != nil {
			if updated, err := time.Parse(time.RFC3339Nano, *item.UpdatedAt); err == nil {
				info.UpdatedAt = timestamppb.New(updated)
			}
		}
		sessions = append(sessions, info)
	}
	return sessions, next.encode(), nil
}

func (d *Driver) sessionWorkdir(workdir string) (string, error) {
	cwd, err := filepath.Abs(workdir)
	if err != nil {
		return "", err
	}
	if d.isGeminiPreset() {
		// Gemini's CLI uses the process directory for project history while
		// session/load resolves the path supplied on the wire.
		cwd = canonicalSessionDir(cwd)
	}
	return cwd, nil
}

func canonicalSessionDir(dir string) string {
	if resolved, err := filepath.EvalSymlinks(dir); err == nil {
		return resolved
	}
	return filepath.Clean(dir)
}

func undeclaredCapability(capability string) error {
	return unsupportedSelection("The ACP handshake did not advertise " + capability)
}

func missingSessionMethod(method string) error {
	return unsupportedSelection("ACP " + method + " returned -32601 (method not found)")
}

// ACP chooses the native page size. Preserve the offset within a partially
// consumed page so the next call can return the remaining sessions.
type sessionListCursor struct {
	Cursor      string `json:"cursor"`
	Offset      int    `json:"offset"`
	GeminiAfter string `json:"geminiAfter,omitempty"`
}

const sessionCursorPrefix = "agentd-acp:"

func decodeSessionCursor(value string) (sessionListCursor, error) {
	encoded, wrapped := strings.CutPrefix(value, sessionCursorPrefix)
	if !wrapped {
		return sessionListCursor{Cursor: value}, nil
	}
	var page sessionListCursor
	data, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil || json.Unmarshal(data, &page) != nil || page.Offset < 0 ||
		page.GeminiAfter != "" && (page.Cursor != "" || page.Offset != 0) {
		return sessionListCursor{}, errors.New("invalid ACP session list cursor")
	}
	return page, nil
}

func (page sessionListCursor) encode() string {
	if page.Offset == 0 && page.GeminiAfter == "" && !strings.HasPrefix(page.Cursor, sessionCursorPrefix) {
		return page.Cursor
	}
	data, _ := json.Marshal(page)
	return sessionCursorPrefix + base64.RawURLEncoding.EncodeToString(data)
}
