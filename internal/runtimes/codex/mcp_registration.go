package codex

import (
	"context"
	"encoding/json"
	"net/url"
	"time"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

// Codex reports null for a thread-wide registration and omits the field on
// legacy replies. Keep the two wire values distinct when authorizing requests.
const threadMCPRegistration = "null"

func isLockedMCP(server *pb.McpServerSpec) bool {
	// An elicitation carries no tool identity, so a per-tool allowlist
	// cannot establish which action this request represents.
	return server.GetLocked() && len(server.GetAllowedTools()) == 0
}

func (s *session) mayAutoAcceptMCP() bool {
	return s.approvalMode == "auto_safe" ||
		(!s.hostQuestions && s.approvalMode != "unattended" && s.approvalMode != "ask")
}

func (s *session) eligibleMCPRegistrations(ctx context.Context, cwd string, servers []*pb.McpServerSpec) map[string]*pb.McpServerSpec {
	if !s.mayAutoAcceptMCP() {
		return nil
	}
	candidates := make(map[string]*pb.McpServerSpec)
	for _, server := range servers {
		if isLockedMCP(server) {
			candidates[server.GetName()] = server
		}
	}
	if len(candidates) == 0 {
		return nil
	}
	// Eliminate names inherited from effective user/project/managed config.
	// The registration lookup below also eliminates plugin-supplied servers.
	probeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var config struct {
		Config *struct {
			MCPServers map[string]json.RawMessage `json:"mcp_servers"`
		} `json:"config"`
	}
	if s.call(probeCtx, "config/read", struct {
		Cwd string `json:"cwd,omitempty"`
	}{cwd}, &config) != nil ||
		config.Config == nil || config.Config.MCPServers == nil {
		return nil
	}
	for name := range config.Config.MCPServers {
		delete(candidates, name)
	}
	return candidates
}

func (s *session) verifyMCPRegistrations(ctx context.Context, threadID string, candidates map[string]*pb.McpServerSpec) map[string]string {
	if len(candidates) == 0 {
		return nil
	}
	probeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	verified := make(map[string]string)
	for name, server := range candidates {
		var result struct {
			Data []struct {
				Name          string
				EnvironmentID json.RawMessage `json:"environmentId"`
				PluginID      json.RawMessage `json:"pluginId"`
				HTTPOrigin    *string         `json:"httpOrigin"`
			}
			NextCursor string
		}
		params := struct {
			ThreadID   string `json:"threadId"`
			ServerName string `json:"serverName"`
		}{threadID, name}
		if s.call(probeCtx, "mcpServerStatus/list", params, &result) != nil || len(result.Data) != 1 || result.NextCursor != "" {
			continue
		}
		entry := result.Data[0]
		if entry.Name == name && string(entry.EnvironmentID) == threadMCPRegistration && string(entry.PluginID) == "null" &&
			matchesMCPOrigin(server, entry.HTTPOrigin) {
			verified[name] = threadMCPRegistration
		}
	}
	return verified
}

func matchesMCPOrigin(server *pb.McpServerSpec, origin *string) bool {
	if server.GetTransport() == "stdio" {
		return origin == nil
	}
	endpoint, err := url.Parse(server.GetEndpoint())
	return err == nil && origin != nil && *origin == endpoint.Scheme+"://"+endpoint.Host
}
