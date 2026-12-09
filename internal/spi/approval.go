package spi

import agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"

// EffectiveUserQuestionsMode is for drivers that support host interaction.
// Existing callers can independently request user questions in auto mode.
func EffectiveUserQuestionsMode(spec *agentdv1.RunSpec) string {
	if spec.GetApprovalMode() == "unattended" {
		return "unattended"
	}
	if mode := spec.GetUserQuestionsMode(); mode != "" {
		return mode
	}
	if spec.GetApprovalMode() == "ask" {
		return "host"
	}
	return ""
}
