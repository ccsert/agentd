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

func applySessionCapabilities(caps *agentdv1.RuntimeCapabilities, agent acpsdk.AgentCapabilities) {
	caps.SupportsFork = agent.SessionCapabilities.Fork != nil
	caps.SupportsSessionList = agent.SessionCapabilities.List != nil
	caps.SupportsImageInput = agent.PromptCapabilities.Image
}

func forkNativeSession(ctx context.Context, conn *acpsdk.ClientSideConnection, handle acpsdk.SessionId, cwd string, servers []acpsdk.McpServer, supported bool) (acpsdk.SessionId, []acpsdk.SessionConfigOption, error) {
	if !supported {
		return "", nil, unsupportedSessionMethod("session/fork")
	}
	resp, err := conn.UnstableForkSession(ctx, acpsdk.UnstableForkSessionRequest{
		SessionId: handle, Cwd: cwd, McpServers: servers,
	})
	if rpcErrorCode(err, -32601) {
		return "", nil, unsupportedSessionMethod("session/fork")
	}
	if err != nil {
		return "", nil, fmt.Errorf("ACP fork session: %w", safeRPCError(err))
	}
	if resp.SessionId == handle {
		return "", nil, errors.New("ACP session/fork returned the source session ID")
	}
	return resp.SessionId, resp.ConfigOptions, nil
}

func (d *Driver) ListSessions(ctx context.Context, workdir string, limit int, cursor string) ([]*agentdv1.RuntimeSessionInfo, string, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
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
		cwd, err := filepath.Abs(workdir)
		if err != nil {
			return nil, "", fmt.Errorf("resolve ACP workdir: %w", err)
		}
		params.Cwd = &cwd
	}
	path, err := exec.LookPath(d.spec.Executable)
	if err != nil {
		return nil, "", fmt.Errorf("find ACP executable: %w", err)
	}
	cmd := exec.CommandContext(ctx, path, d.spec.Args...)
	cmd.Env = d.filterEnvironment(cmd.Environ())
	// The session supervisor terminates the process group on Close.
	cmd.Cancel = nil
	sess, _, err := startSession(cmd, "", false, "", nil)
	if err != nil {
		return nil, "", err
	}
	defer sess.Close(context.Background(), true)

	init, err := sess.conn.Initialize(ctx, acpsdk.InitializeRequest{
		ProtocolVersion: acpsdk.ProtocolVersionNumber,
		ClientInfo:      &acpsdk.Implementation{Name: "agentd", Version: "0.2.0"},
	})
	if err != nil {
		return nil, "", fmt.Errorf("ACP initialize: %w", safeRPCError(err))
	}
	if init.ProtocolVersion != acpsdk.ProtocolVersionNumber {
		return nil, "", fmt.Errorf("unsupported ACP protocol version %d", init.ProtocolVersion)
	}
	if init.AgentCapabilities.SessionCapabilities.List == nil {
		return nil, "", unsupportedSessionMethod("session/list")
	}
	result, err := sess.conn.ListSessions(ctx, params)
	if rpcErrorCode(err, -32601) {
		return nil, "", unsupportedSessionMethod("session/list")
	}
	if err != nil {
		return nil, "", fmt.Errorf("ACP list sessions: %w", safeRPCError(err))
	}
	if page.Offset > len(result.Sessions) {
		return nil, "", errors.New("ACP session list cursor no longer matches the native page")
	}
	items := result.Sessions[page.Offset:]
	next := sessionListCursor{}
	if limit > 0 && len(items) > limit {
		items = items[:limit]
		next = sessionListCursor{Cursor: page.Cursor, Offset: page.Offset + limit}
	} else if result.NextCursor != nil {
		next.Cursor = *result.NextCursor
	}

	sessions := make([]*agentdv1.RuntimeSessionInfo, 0, len(items))
	for _, item := range items {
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

func unsupportedSessionMethod(method string) error {
	return fmt.Errorf("%s: ACP agent does not support %s", agentdv1.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, method)
}

// ACP chooses the native page size. Preserve the offset within a partially
// consumed page so the next call can return the remaining sessions.
type sessionListCursor struct {
	Cursor string `json:"cursor"`
	Offset int    `json:"offset"`
}

const sessionCursorPrefix = "agentd-acp:"

func decodeSessionCursor(value string) (sessionListCursor, error) {
	encoded, wrapped := strings.CutPrefix(value, sessionCursorPrefix)
	if !wrapped {
		return sessionListCursor{Cursor: value}, nil
	}
	var page sessionListCursor
	data, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil || json.Unmarshal(data, &page) != nil || page.Offset < 0 {
		return sessionListCursor{}, errors.New("invalid ACP session list cursor")
	}
	return page, nil
}

func (page sessionListCursor) encode() string {
	if page.Offset == 0 && !strings.HasPrefix(page.Cursor, sessionCursorPrefix) {
		return page.Cursor
	}
	data, _ := json.Marshal(page)
	return sessionCursorPrefix + base64.RawURLEncoding.EncodeToString(data)
}
