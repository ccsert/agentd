package core

import (
	"errors"
	"net/url"
	"slices"
	"strings"
	"unicode"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

// Only platform defaults can opt in. Ambiguous names must be rejected before
// mergeMCPServers collapses them and before optional transport filtering.
func validateMCPDefaults(servers []*pb.McpServerSpec) error {
	for i, s := range servers {
		if !s.GetAllowEphemeralBearerToken() {
			continue
		}
		endpoint, err := url.Parse(s.GetEndpoint())
		if !s.GetLocked() || s.GetTransport() != "http" || s.GetBearerToken() != "" ||
			strings.TrimSpace(s.GetName()) == "" || err != nil || endpoint.Hostname() == "" ||
			(endpoint.Scheme != "https" && endpoint.Scheme != "http") || endpoint.User != nil {
			return policyRejected("ephemeral MCP credentials require a named locked HTTP endpoint without static credentials")
		}
		for j, other := range servers {
			if i == j || s.GetName() != other.GetName() {
				continue
			}
			if len(s.GetTargetRuntimes()) == 0 || slices.ContainsFunc(s.GetTargetRuntimes(), func(runtime string) bool { return targetsRuntime(other, runtime) }) {
				return policyRejected("ambiguous ephemeral MCP service name")
			}
		}
	}
	return nil
}

// Servers here are per-Run clones of selected defaults. Hooks provide only
// token values; they cannot alter endpoint, transport or tool permissions.
func applyMCPBearerTokens(spec *pb.RunSpec, tokens map[string]string) error {
	for name, token := range tokens {
		i := slices.IndexFunc(spec.GetMcpServers(), func(s *pb.McpServerSpec) bool { return s.GetName() == name })
		if i < 0 || !spec.McpServers[i].GetAllowEphemeralBearerToken() {
			return errors.New("MCP token target is not an enabled platform service")
		}
		server := spec.McpServers[i]
		if server.BearerToken != "" {
			return errors.New("duplicate ephemeral MCP credential")
		}
		if token == "" || strings.IndexFunc(token, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) >= 0 {
			return errors.New("invalid ephemeral MCP credential")
		}
		server.BearerToken = token
	}
	return nil
}
