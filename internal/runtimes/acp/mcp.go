package acp

import (
	"fmt"
	"maps"
	"slices"

	"agentd.dev/agentd/internal/spi"
	acpsdk "github.com/coder/acp-go-sdk"
)

func mcpServers(req spi.OpenRequest) ([]acpsdk.McpServer, error) {
	if req.Host != nil {
		for _, value := range req.Spec.GetRunCredentials() {
			req.Host.RegisterSecret(value)
		}
		for _, server := range req.Spec.GetMcpServers() {
			if token := server.GetBearerToken(); token != "" {
				req.Host.RegisterSecret(token)
			}
		}
	}
	servers := make([]acpsdk.McpServer, 0, len(req.Spec.GetMcpServers()))
	for _, server := range req.Spec.GetMcpServers() {
		name := server.GetName()
		if name == "" {
			return nil, fmt.Errorf("ACP MCP server name is required")
		}
		if len(server.GetAllowedTools()) != 0 {
			return nil, unsupportedSelection(refuseMCPAllowedTools)
		}
		switch server.GetTransport() {
		case "http":
			if server.GetEndpoint() == "" {
				return nil, fmt.Errorf("ACP MCP server %q HTTP endpoint is required", name)
			}
			headers := []acpsdk.HttpHeader{}
			if token := server.GetBearerToken(); token != "" {
				headers = append(headers, acpsdk.HttpHeader{Name: "Authorization", Value: "Bearer " + token})
			}
			servers = append(servers, acpsdk.McpServer{Http: &acpsdk.McpServerHttpInline{
				Type: "http", Name: name, Url: server.GetEndpoint(), Headers: headers,
			}})
		case "stdio":
			if server.GetCommand() == "" {
				return nil, fmt.Errorf("ACP MCP server %q stdio command is required", name)
			}
			env := make([]acpsdk.EnvVariable, 0, len(server.GetEnv()))
			for _, key := range slices.Sorted(maps.Keys(server.GetEnv())) {
				env = append(env, acpsdk.EnvVariable{Name: key, Value: server.GetEnv()[key]})
			}
			servers = append(servers, acpsdk.McpServer{Stdio: &acpsdk.McpServerStdio{
				Name: name, Command: server.GetCommand(), Args: server.GetArgs(), Env: env,
			}})
		default:
			return nil, fmt.Errorf("ACP MCP server %q uses transport %q, which the ACP MCP projection has not implemented", name, server.GetTransport())
		}
	}
	return servers, nil
}
