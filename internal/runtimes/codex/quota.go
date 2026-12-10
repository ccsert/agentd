package codex

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"time"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type probeRateLimits struct {
	RateLimits          json.RawMessage `json:"rateLimits"`
	RateLimitsByLimitID json.RawMessage `json:"rateLimitsByLimitId"`
}

func (r probeRateLimits) windows() []*agentdv1.RuntimeQuotaWindow {
	var buckets map[string]json.RawMessage
	_ = json.Unmarshal(r.RateLimitsByLimitID, &buckets)
	var windows []*agentdv1.RuntimeQuotaWindow
	for _, id := range slices.Sorted(maps.Keys(buckets)) {
		for _, window := range probeQuotaWindows(buckets[id]) {
			window.WindowId = id + "/" + window.WindowId
			windows = append(windows, window)
		}
	}
	if len(windows) == 0 {
		return probeQuotaWindows(r.RateLimits)
	}
	return windows
}

// The account response may include native primary/secondary rate limits or a
// list of windows. Treat this extension as best-effort account metadata.
func probeQuotaWindows(raw json.RawMessage) []*agentdv1.RuntimeQuotaWindow {
	var windows []*agentdv1.RuntimeQuotaWindow
	appendWindow := func(raw json.RawMessage, fallbackID string) {
		if window := probeQuotaWindow(raw, fallbackID); window != nil {
			windows = append(windows, window)
		}
	}
	var entries []json.RawMessage
	if json.Unmarshal(raw, &entries) == nil {
		for i, entry := range entries {
			appendWindow(entry, fmt.Sprintf("window-%d", i+1))
		}
		return windows
	}
	var limits struct {
		Primary   json.RawMessage `json:"primary"`
		Secondary json.RawMessage `json:"secondary"`
	}
	if json.Unmarshal(raw, &limits) == nil {
		appendWindow(limits.Primary, "primary")
		appendWindow(limits.Secondary, "secondary")
	}
	return windows
}

func probeQuotaWindow(raw json.RawMessage, fallbackID string) *agentdv1.RuntimeQuotaWindow {
	var window struct {
		ID, WindowID, Label, Unit string
		UsedPercent               *float64
		Remaining, Limit          *int64
		WindowDurationMins        int64
		ResetsAt                  json.RawMessage
	}
	if json.Unmarshal(raw, &window) != nil {
		return nil
	}
	out := &agentdv1.RuntimeQuotaWindow{
		WindowId: window.WindowID, Label: window.Label, Unit: window.Unit, ResetsAt: probeQuotaReset(window.ResetsAt),
	}
	if window.UsedPercent == nil && window.Remaining == nil && window.Limit == nil && out.ResetsAt == nil && window.WindowDurationMins <= 0 {
		return nil
	}
	if out.WindowId == "" {
		out.WindowId = window.ID
	}
	if out.WindowId == "" {
		out.WindowId = fallbackID
	}
	if out.Label == "" && window.WindowDurationMins > 0 {
		out.Label = fmt.Sprintf("%d min", window.WindowDurationMins)
	}
	if window.UsedPercent != nil {
		out.UsedPercent = *window.UsedPercent
	}
	if window.Remaining != nil {
		out.Remaining = *window.Remaining
	}
	if window.Limit != nil {
		out.Limit = *window.Limit
	}
	return out
}

func probeQuotaReset(raw json.RawMessage) *timestamppb.Timestamp {
	var seconds *int64
	var reset time.Time
	if json.Unmarshal(raw, &seconds) == nil && seconds != nil {
		reset = time.Unix(*seconds, 0)
	} else if json.Unmarshal(raw, &reset) != nil || reset.IsZero() {
		return nil
	}
	ts := timestamppb.New(reset)
	if !ts.IsValid() {
		return nil
	}
	return ts
}
