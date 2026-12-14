package qwen

import (
	"encoding/json"
	"net/url"
	"strings"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func mcpServers(req spi.OpenRequest) (map[string]any, error) {
	servers := map[string]any{}
	for _, m := range req.Spec.McpServers {
		if m == nil || strings.TrimSpace(m.Name) == "" || servers[m.Name] != nil || m.Name == "__proto__" {
			return nil, unsupported("invalid MCP server name")
		}
		if m.Locked || len(m.AllowedTools) > 0 {
			return nil, unsupported("locked MCP or allowed_tools")
		}
		config := map[string]any{}
		switch m.Transport {
		case "stdio":
			if strings.TrimSpace(m.Command) == "" || m.Endpoint != "" || m.BearerToken != "" {
				return nil, unsupported("invalid stdio MCP configuration")
			}
			config["command"] = m.Command
			if len(m.Args) > 0 {
				config["args"] = m.Args
			}
			if len(m.Env) > 0 {
				config["env"] = m.Env
			}
			for _, v := range m.Env {
				if v != "" && req.Host != nil {
					req.Host.RegisterSecret(v)
				}
			}
		case "http":
			u, err := url.Parse(m.Endpoint)
			if err != nil || u.Host == "" || u.User != nil || (u.Scheme != "http" && u.Scheme != "https") || m.Command != "" || len(m.Env) > 0 || len(m.Args) > 0 {
				return nil, unsupported("invalid HTTP MCP configuration")
			}
			config["httpUrl"] = m.Endpoint
			if m.BearerToken != "" {
				config["headers"] = map[string]string{"Authorization": "Bearer " + m.BearerToken}
				if req.Host != nil {
					req.Host.RegisterSecret(m.BearerToken)
				}
			}
		default:
			return nil, unsupported("MCP transport")
		}
		servers[m.Name] = config
	}
	return servers, nil
}

func (s *session) initialize() {
	if len(s.servers) == 0 {
		s.request(s.initID, "initialize")
		return
	}
	request := map[string]any{"subtype": "initialize", "mcpServers": s.servers}
	envelope := map[string]any{"type": "control_request", "request_id": s.initID, "request": request}
	s.send("", envelope)
	s.servers = nil
	request["mcpServers"] = "[REDACTED]"
	safe, _ := json.Marshal(envelope)
	s.emit(&pb.RecordEnvelope{Redacted: true, Payload: &pb.RecordEnvelope_NativeFrame{NativeFrame: &pb.NativeFrame{FrameType: "control_request", RawJson: string(safe), ProtocolFamily: pb.ProtocolFamily_PROTOCOL_FAMILY_QWEN, Direction: pb.FrameDirection_FRAME_DIRECTION_OUTBOUND}}}, false)
}
