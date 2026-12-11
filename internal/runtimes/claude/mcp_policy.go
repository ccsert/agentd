package claude

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

const restrictedStartupTimeout = 10 * time.Second

type mcpPolicy struct {
	servers map[string]*pb.McpServerSpec
	rules   []string
	allowed map[string]bool // qualified tool name -> locked
}

func unsupportedMCP(reason string) error {
	return &spi.StartupError{Code: pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION,
		Message: "Claude cannot enforce mcp_allowed_tools: " + reason}
}

func newMCPPolicy(spec *pb.RunSpec) (*mcpPolicy, error) {
	servers := spec.GetMcpServers()
	if !slices.ContainsFunc(servers, func(server *pb.McpServerSpec) bool {
		return len(server.GetAllowedTools()) > 0
	}) {
		return nil, nil
	}
	if spec.GetUserConfigurationMode() != "exclude" {
		return nil, unsupportedMCP("user_configuration_mode=exclude is required to verify MCP server provenance")
	}
	p := &mcpPolicy{servers: make(map[string]*pb.McpServerSpec, len(servers))}
	for _, server := range servers {
		name := server.GetName()
		// A trailing underscore can overlap the server/tool separator.
		if !validToolSegment(name) || strings.HasSuffix(name, "_") || p.servers[name] != nil {
			return nil, unsupportedMCP("injected MCP server names must be unique and unambiguous")
		}
		for _, tool := range server.GetAllowedTools() {
			if !validToolSegment(tool) {
				return nil, unsupportedMCP("allowed MCP tool names must be unambiguous")
			}
		}
		p.servers[name] = server
		if len(server.GetAllowedTools()) != 0 {
			p.rules = append(p.rules, "mcp__"+name+"__*")
		}
	}
	return p, nil
}

func validToolSegment(name string) bool {
	return name != "" && !strings.Contains(name, "__") && strings.IndexFunc(name, func(r rune) bool {
		return !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '_' || r == '-')
	}) < 0
}

type claudeSettings struct {
	Effective struct {
		Permissions struct {
			Ask []string
		}
	}
	Applied struct{ Model string }
}

func (p *mcpPolicy) settings() string {
	settings := struct {
		Permissions struct {
			Ask []string `json:"ask"`
		} `json:"permissions"`
	}{}
	settings.Permissions.Ask = p.rules
	raw, _ := json.Marshal(settings)
	return string(raw)
}

type mcpStatus struct {
	Servers []struct {
		Name, Source, Scope, Status string
		Tools                       []struct{ Name string }
	} `json:"mcpServers"`
}

func (p *mcpPolicy) verifyStatus(status mcpStatus) (bool, error) {
	ready := true
	seen := make(map[string]bool, len(status.Servers))
	allowed := make(map[string]bool)
	for _, entry := range status.Servers {
		server := p.servers[entry.Name]
		if server == nil || seen[entry.Name] || entry.Source != "dynamic" || entry.Scope != "dynamic" {
			return false, unsupportedMCP("mcp_status reported an unknown, ambiguous or non-injected MCP registration")
		}
		seen[entry.Name] = true
		if entry.Status == "pending" || entry.Status == "connecting" {
			ready = false
			continue
		}
		if entry.Status != "connected" || entry.Tools == nil {
			return false, unsupportedMCP("mcp_status did not confirm a connected server and its tool names")
		}
		tools := make(map[string]bool, len(entry.Tools))
		for _, tool := range entry.Tools {
			if !validToolSegment(tool.Name) || tools[tool.Name] {
				return false, unsupportedMCP("mcp_status reported ambiguous MCP tool names")
			}
			tools[tool.Name] = true
			if len(server.GetAllowedTools()) == 0 || slices.Contains(server.GetAllowedTools(), tool.Name) {
				allowed["mcp__"+entry.Name+"__"+tool.Name] = server.GetLocked()
			}
		}
		for _, name := range server.GetAllowedTools() {
			if !tools[name] {
				return false, unsupportedMCP("mcp_status did not confirm an allowed MCP tool")
			}
		}
	}
	if len(seen) != len(p.servers) {
		return false, unsupportedMCP("mcp_status did not confirm every injected MCP server")
	}
	if ready {
		p.allowed = allowed
	}
	return ready, nil
}

func (p *mcpPolicy) verify(ctx context.Context, s *session) error {
	ctx, cancel := context.WithTimeout(ctx, restrictedStartupTimeout)
	defer cancel()
	if err := s.startupControl(ctx, "initialize", initializeID, nil); err != nil {
		return err
	}
	var settings claudeSettings
	if err := s.startupControl(ctx, "get_settings", settingsID, &settings); err != nil {
		return err
	}
	for _, rule := range p.rules {
		if !slices.Contains(settings.Effective.Permissions.Ask, rule) {
			return unsupportedMCP("get_settings did not confirm the required permissions.ask rules")
		}
	}
	for attempt := 0; ; attempt++ {
		var status mcpStatus
		if err := s.startupControl(ctx, "mcp_status", fmt.Sprintf("%s%d", mcpStatusIDPrefix, attempt), &status); err != nil {
			return err
		}
		if ready, err := p.verifyStatus(status); ready || err != nil {
			return err
		}
		timer := time.NewTimer(50 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return unsupportedMCP("mcp_status did not confirm the injected MCP servers before the startup deadline")
		case <-timer.C:
		}
	}
}

const (
	settingsID        = "agentd-get-settings"
	mcpStatusIDPrefix = "agentd-mcp-status-"
)

type startupExchange struct {
	id    string
	reply chan controlReply
}

func (s *session) startupControl(ctx context.Context, subtype, id string, out any) error {
	exchange := &startupExchange{id: id, reply: make(chan controlReply, 1)}
	s.mu.Lock()
	s.startup = exchange
	err := s.write(ctx, newControlRequest(subtype, id))
	s.mu.Unlock()
	if err != nil {
		return unsupportedMCP(fmt.Sprintf("%s request could not be sent", subtype))
	}
	select {
	case <-ctx.Done():
		return unsupportedMCP(subtype + " verification timed out or was cancelled")
	case <-s.done:
		return unsupportedMCP(subtype + " verification ended before a response arrived")
	case reply := <-exchange.reply:
		if reply.Subtype != "success" || !validControlPayload(reply.Payload, out) {
			return unsupportedMCP(subtype + " did not return a verifiable response")
		}
	}
	return nil
}

func validControlPayload(raw json.RawMessage, out any) bool {
	if len(raw) == 0 || raw[0] != '{' {
		return false
	}
	return out == nil || json.Unmarshal(raw, out) == nil
}
