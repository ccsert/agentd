package spi

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

type AgentContextProvider interface {
	SelfContext(ctx context.Context, runID string) (*agentdv1.RunSummary, error)
	ListSiblings(ctx context.Context, runID string, limit int) (*agentdv1.ListSiblingRunsResponse, error)
	SiblingDiff(ctx context.Context, requesterRunID, targetRunID string, includePatch bool, maxPatchBytes int) (*agentdv1.GetRunDiffResponse, error)
	ReadSiblingTail(ctx context.Context, requesterRunID, targetRunID string, limit int) ([]*agentdv1.RecordEnvelope, error)
	MessageSibling(ctx context.Context, requesterRunID, targetRunID, commandID, content string) (*agentdv1.CommandResult, error)
}

type AgentBrokerSession interface {
	MCPServer() *agentdv1.McpServerSpec
	Close(ctx context.Context) error
}

// AgentBrokerRevoker cancels active scoped requests without waiting for them.
type AgentBrokerRevoker interface {
	Revoke()
}

type AgentBrokerFactory interface {
	Open(ctx context.Context, runID, workspaceGroup string, visibility agentdv1.AgentVisibility, api AgentContextProvider) (AgentBrokerSession, error)
}

const (
	ScopedRunIDEnv          = "AGENTD_RUN_ID"
	ScopedWorkspaceGroupEnv = "AGENTD_WORKSPACE_GROUP"
	ScopedRunTokenEnv       = "AGENTD_RUN_TOKEN"
	ScopedEndpointEnv       = "AGENTD_ENDPOINT"
)

// ScopedRunEnvironment exposes the reserved per-run values to drivers that
// otherwise keep subprocess environment configuration separate from credentials.
func ScopedRunEnvironment(spec *agentdv1.RunSpec) []string {
	credentials := spec.GetRunCredentials()
	if spec.GetAgentVisibility() < agentdv1.AgentVisibility_AGENT_VISIBILITY_SIBLINGS_READONLY || credentials[ScopedRunTokenEnv] == "" {
		return nil
	}
	var env []string
	for _, key := range []string{ScopedRunIDEnv, ScopedWorkspaceGroupEnv, ScopedRunTokenEnv, ScopedEndpointEnv} {
		if value, ok := credentials[key]; ok {
			env = append(env, key+"="+value)
		}
	}
	return env
}

// MergeRunEnvironment merges validated WorkspaceSpec.EnvVars and scoped sibling
// environment entries onto base without leaking unrelated run credentials.
func MergeRunEnvironment(base []string, spec *agentdv1.RunSpec) ([]string, error) {
	overrides := make(map[string]string)
	for _, key := range slices.Sorted(maps.Keys(spec.GetWorkspace().GetEnvVars())) {
		value := spec.GetWorkspace().GetEnvVars()[key]
		if key == "" || strings.ContainsAny(key, "=\x00") || strings.ContainsRune(value, 0) {
			return nil, errors.New("invalid run environment entry")
		}
		overrides[key] = value
	}
	for _, entry := range ScopedRunEnvironment(spec) {
		key, value, ok := strings.Cut(entry, "=")
		if ok && key != "" {
			overrides[key] = value
		}
	}
	if len(overrides) == 0 {
		return nil, nil
	}
	out := make([]string, 0, len(base)+len(overrides))
	for _, entry := range base {
		key, _, ok := strings.Cut(entry, "=")
		if ok {
			if _, replaced := overrides[key]; replaced {
				continue
			}
		}
		out = append(out, entry)
	}
	for _, key := range slices.Sorted(maps.Keys(overrides)) {
		out = append(out, key+"="+overrides[key])
	}
	return out, nil
}
