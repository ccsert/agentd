package runtimes

import "encoding/json"

// ModelContextLimit is embedded in vendor model probe payloads. Keep optional
// extensions independent of the rest of the catalog when a peer changes a type.
type ModelContextLimit struct {
	ContextWindow    json.RawMessage `json:"contextWindow"`
	ContextWindowAlt json.RawMessage `json:"context_window"`
	MaxContextTokens json.RawMessage `json:"maxContextTokens"`
	InputTokenLimit  json.RawMessage `json:"inputTokenLimit"`
}

func (m ModelContextLimit) ContextTokens() int64 {
	for _, raw := range []json.RawMessage{m.ContextWindow, m.ContextWindowAlt, m.MaxContextTokens, m.InputTokenLimit} {
		var tokens int64
		if json.Unmarshal(raw, &tokens) == nil && tokens > 0 {
			return tokens
		}
	}
	return 0
}
