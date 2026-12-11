package spi

import (
	"slices"
	"strings"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

// EffectiveUserQuestionsMode is for drivers that support host interaction.
// Existing callers can independently request user questions in auto mode.
func EffectiveUserQuestionsMode(spec *agentdv1.RunSpec) string {
	if spec.GetApprovalMode() == "unattended" {
		return "unattended"
	}
	if mode := spec.GetUserQuestionsMode(); mode != "" {
		return mode
	}
	if spec.GetApprovalMode() == "ask" || spec.GetApprovalMode() == "auto_safe" {
		return "host"
	}
	return ""
}

// CallbackApprovalModes returns the modes supported by drivers that can
// receive permission callbacks and decide whether to forward or decline them.
func CallbackApprovalModes() []string {
	return []string{"auto", "ask", "unattended", "auto_safe"}
}

// LockedMCPToolPolicy captures injected servers only. Drivers must supply a
// programmatic tool name from a trusted runtime callback, never a display title
// or a value inside tool arguments.
type LockedMCPToolPolicy map[string][]string

func NewLockedMCPToolPolicy(spec *agentdv1.RunSpec) LockedMCPToolPolicy {
	if spec.GetApprovalMode() != "auto_safe" {
		return nil
	}
	policy := make(LockedMCPToolPolicy)
	for _, server := range spec.GetMcpServers() {
		name := server.GetName()
		if server.GetLocked() && validMCPToolSegment(name) {
			policy[name] = slices.Clone(server.GetAllowedTools())
		}
	}
	return policy
}

func (p LockedMCPToolPolicy) Allows(name string) bool {
	qualified, ok := strings.CutPrefix(name, "mcp__")
	if !ok {
		return false
	}
	server, tool, ok := strings.Cut(qualified, "__")
	if !ok || !validMCPToolSegment(server) || !validMCPToolSegment(tool) {
		return false
	}
	allowed, locked := p[server]
	return locked && (len(allowed) == 0 || slices.Contains(allowed, tool))
}

func validMCPToolSegment(value string) bool {
	return value != "" && !strings.Contains(value, "__") && strings.IndexFunc(value, func(r rune) bool {
		return !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '_' || r == '-')
	}) < 0
}
