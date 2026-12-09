package cli

import (
	"fmt"
	"math"
	"strconv"
	"strings"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func compactTokens(tokens int64) string {
	value, suffix := float64(tokens), ""
	switch {
	case tokens >= 1_000_000_000:
		value, suffix = value/1e9, "b"
	case tokens >= 1_000_000:
		value, suffix = value/1e6, "m"
	case tokens >= 1_000:
		value, suffix = value/1e3, "k"
	default:
		return strconv.FormatInt(tokens, 10)
	}
	return strings.TrimSuffix(fmt.Sprintf("%.1f", value), ".0") + suffix
}

func (ui terminalUI) contextOccupancy(usage *pb.UsageMetrics, separator string) string {
	used, window := usage.GetContextUsedTokens(), usage.GetContextWindowTokens()
	switch {
	case used > 0 && window > 0:
		ratio := float64(used) / float64(window)
		style := dim
		switch {
		case ratio >= 0.95:
			style = red
		case ratio >= 0.80:
			style = yellow
		}
		return ui.paint(style, fmt.Sprintf("%s%s%s (%.0f%%)", compactTokens(used), separator, compactTokens(window), math.Floor(ratio*100)))
	case used > 0:
		return fmt.Sprintf(ui.text("%s used", "已用 %s"), compactTokens(used))
	case window > 0:
		return fmt.Sprintf(ui.text("%s limit", "上限 %s"), compactTokens(window))
	default:
		return ""
	}
}

func modelContextSummary(rt *pb.RuntimeDescriptor) string {
	defaultID := rt.GetDefaultModel()
	if defaultID == "" {
		for _, model := range rt.GetModels() {
			if model.GetIsDefault() {
				defaultID = model.GetId()
				break
			}
		}
	}
	var first *pb.ModelDescriptor
	for _, model := range rt.GetModels() {
		if model.GetContextWindow() <= 0 {
			continue
		}
		if model.GetId() == defaultID {
			return textCell(defaultID) + " (" + compactTokens(model.GetContextWindow()) + ")"
		}
		if first == nil {
			first = model
		}
	}
	if first == nil {
		return textCell(defaultID)
	}
	detail := textCell(first.GetId()) + " (" + compactTokens(first.GetContextWindow()) + ")"
	if defaultID == "" {
		return detail
	}
	return textCell(defaultID) + " · " + detail
}
