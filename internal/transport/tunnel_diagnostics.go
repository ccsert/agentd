package transport

import (
	"errors"
	"regexp"
	"strings"

	"agentd.dev/agentd/internal/core"
)

// classifyStartupHint maps common startup/workspace errors to static,
// non-subprocess-leaking diagnostic hints so operators can distinguish HTTP
// transport blocks, auth failures, missing branches, and credential errors.
func classifyStartupHint(err error) string {
	if err == nil {
		return ""
	}
	lower := strings.ToLower(err.Error())
	if errors.Is(err, core.ErrWorkspacePrecondition) {
		return workspaceStartupHint(lower)
	}
	switch {
	case strings.Contains(lower, "reasoning_effort") || strings.Contains(lower, "reasoning effort") || strings.Contains(lower, "thought_level"):
		return "requested reasoning_effort is not supported by this runtime or model"
	case strings.Contains(lower, "approval_mode"):
		return "requested approval_mode is not supported by this runtime"
	case strings.Contains(lower, "allowed_tools"):
		return "per-server MCP allowed_tools is not supported by this runtime"
	case strings.Contains(lower, "requested model") || strings.Contains(lower, "model selection") || strings.Contains(lower, "select model"):
		return "requested model is not supported by this runtime"
	case strings.Contains(lower, "cwd does not match"):
		return "native session resume failed because the workspace directory changed"
	case strings.Contains(lower, "unknown session") || strings.Contains(lower, "session not found"):
		return "native session handle was not found on this host"
	case strings.Contains(lower, "could not initialize"):
		return "runtime failed during ACP initialize handshake; verify the runtime binary and local state"
	case strings.Contains(lower, "could not create session"):
		return "runtime failed to create a new session during startup (check MCP endpoints or retry)"
	case strings.Contains(lower, "could not resume session") || strings.Contains(lower, "could not fork session"):
		return "runtime failed to restore or fork the session during startup"
	case strings.Contains(lower, "process exited") || strings.Contains(lower, "broken pipe") || strings.Contains(lower, "closed pipe") || strings.Contains(lower, ": eof") || strings.HasSuffix(lower, "eof"):
		return "runtime subprocess exited unexpectedly during startup"
	case strings.Contains(lower, "executable file not found") || strings.Contains(lower, "not found in path"):
		return "runtime executable was not found in host PATH"
	case strings.Contains(lower, "mcp"):
		return "MCP server projection or startup handshake failed"
	default:
		return ""
	}
}

// A bare number can be part of a model, port, branch or temporary path.
var repositoryStatus = regexp.MustCompile(`(?:requested url returned error:|http(?: status)?[: ]|status code:)\s*(?:401|403)\b`)

func workspaceStartupHint(lower string) string {
	switch {
	case strings.Contains(lower, "transport 'http' not allowed"):
		return "plain HTTP git transport is disallowed; use HTTPS or SSH"
	case strings.Contains(lower, "authentication failed") || strings.Contains(lower, "could not read username") || strings.Contains(lower, "terminal prompts disabled") || repositoryStatus.MatchString(lower):
		return "git repository authentication failed; provide valid repository credentials"
	case strings.Contains(lower, "repository credential not found") || strings.Contains(lower, "configured resolver"):
		return "requested repository credential reference could not be resolved"
	case strings.Contains(lower, "remote tracking branch") || strings.Contains(lower, "not a valid object name") || strings.Contains(lower, "couldn't find remote ref"):
		return "requested git branch or base_ref was not found in remote repository"
	case strings.Contains(lower, "not within allowed") || strings.Contains(lower, "outside allowed"):
		return "requested workspace path is outside the host's allowed workspace roots"
	case strings.Contains(lower, "not a directory") || strings.Contains(lower, "no such file or directory"):
		return "requested local workspace path does not exist on the host"
	case strings.Contains(lower, "could not resolve host") || strings.Contains(lower, "connection refused"):
		return "git remote host is unreachable from the host machine"

	default:
		return ""
	}
}
