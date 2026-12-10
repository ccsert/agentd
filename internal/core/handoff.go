package core

import (
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"unicode/utf8"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

const (
	maxHandoffFiles = 24
	maxHandoffTools = 8
)

func handoffText(text string, limit int) string {
	text = strings.TrimSpace(text)
	if len(text) <= limit {
		return text
	}
	for !utf8.RuneStart(text[limit]) {
		limit--
	}
	return strings.Clone(text[:limit])
}

func (o *runOutcome) observeHandoffTool(event *agentdv1.SemanticEvent) {
	var status string
	switch event.GetKind() {
	case agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_STARTED:
		o.handoff.ToolCallsStarted++
		status = "started"
	case agentdv1.SemanticEventKind_SEMANTIC_EVENT_KIND_TOOL_CALL_COMPLETED:
		o.handoff.ToolCallsCompleted++
		status = "completed"
		if event.GetIsError() {
			status = "failed"
		}
	default:
		return
	}
	name := handoffText(event.GetToolName(), 96)
	if name == "" {
		return
	}
	recent := o.handoff.RecentToolSummaries
	if len(recent) == maxHandoffTools {
		copy(recent, recent[1:])
		recent = recent[:len(recent)-1]
	}
	o.handoff.RecentToolSummaries = append(recent, name+": "+status)
}

func (o *runOutcome) fillHandoffText(handoff *agentdv1.RecoveryHandoff, r *Redactor) {
	summary := o.summary
	if strings.TrimSpace(summary) == "" {
		summary = o.previousSummary
	}
	handoff.LastAssistantExcerpt = handoffText(scrub(r, summary), 1200)
	for _, tool := range o.handoff.RecentToolSummaries {
		handoff.RecentToolSummaries = append(handoff.RecentToolSummaries, handoffText(scrub(r, tool), 128))
	}
	handoff.ToolCallsStarted, handoff.ToolCallsCompleted = o.handoff.ToolCallsStarted, o.handoff.ToolCallsCompleted
}

func fillHandoffDiff(handoff *agentdv1.RecoveryHandoff, stats *agentdv1.WorkspaceDiffStats) {
	if stats == nil {
		return
	}
	handoff.FilesChanged, handoff.WorkspaceDirty = stats.GetFilesChanged(), stats.GetDirty()
	handoff.WorkspaceDiffSummary = fmt.Sprintf("%d files changed, +%d/-%d", stats.GetFilesChanged(), stats.GetAdditions(), stats.GetDeletions())
	for _, file := range stats.GetFiles() {
		path := file.GetPath()
		if path == "" || !filepath.IsLocal(path) || len(path) > 180 || strings.ContainsAny(path, "\r\n\t") {
			continue
		}
		handoff.ChangedFiles = append(handoff.ChangedFiles, path)
	}
	slices.Sort(handoff.ChangedFiles)
	handoff.ChangedFiles = slices.Compact(handoff.ChangedFiles)
	handoff.ChangedFiles = handoff.ChangedFiles[:min(maxHandoffFiles, len(handoff.ChangedFiles))]
}
