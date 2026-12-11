package core

import (
	"encoding/json"
	"strconv"
	"unicode/utf8"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

const (
	defaultMaxRecordPayloadBytes = 256 << 10
	minRecordPayloadBytes        = 64
)

// WithMaxRecordPayloadBytes sets the per-field WAL limit before the kernel starts.
// Zero selects the default. Small positive limits are raised to fit the JSON marker.
func (k *Kernel) WithMaxRecordPayloadBytes(limit int) *Kernel {
	k.maxRecordPayloadBytes = defaultMaxRecordPayloadBytes
	if limit > 0 {
		k.maxRecordPayloadBytes = max(limit, minRecordPayloadBytes)
	}
	return k
}

func truncateRecordPayload(rec *agentdv1.RecordEnvelope, limit int) {
	if frame := rec.GetNativeFrame(); len(frame.GetRawJson()) > limit {
		frame.RawJson = truncatedJSON(frame.RawJson, limit)
		frame.Truncated = true
	}
	if event := rec.GetSemanticEvent(); event != nil {
		if len(event.ArgumentsJson) > limit {
			event.ArgumentsJson = truncatedJSON(event.ArgumentsJson, limit)
		}
		if len(event.ResultJson) > limit {
			event.ResultJson = truncatedJSON(event.ResultJson, limit)
		}
		if len(event.Text) > limit {
			suffix := "\n...[truncated, original " + strconv.Itoa(len(event.Text)) + " bytes]"
			event.Text = payloadPrefix(event.Text, limit-len(suffix), false) + suffix
		}
	}
}

func truncatedJSON(raw string, limit int) string {
	header := `{"truncated":true,"original_bytes":` + strconv.Itoa(len(raw)) + `,"preview":`
	budget := limit - len(header) - len(`""}`)
	if budget < 0 {
		return `{"truncated":true,"original_bytes":` + strconv.Itoa(len(raw)) + `}`
	}
	preview, _ := json.Marshal(payloadPrefix(raw, budget, true))
	return header + string(preview) + "}"
}

// payloadPrefix walks only the portion that can fit. JSON budgeting matches
// encoding/json's string escaping, including its default HTML escaping.
func payloadPrefix(s string, budget int, escapeJSON bool) string {
	end := 0
	for end < len(s) && budget > 0 {
		r, size := utf8.DecodeRuneInString(s[end:])
		if r == utf8.RuneError && size == 1 {
			break
		}
		cost := size
		if escapeJSON {
			switch r {
			case '"', '\\', '\b', '\f', '\n', '\r', '\t':
				cost = 2
			case '<', '>', '&', '\u2028', '\u2029':
				cost = 6
			default:
				if r < 0x20 {
					cost = 6
				}
			}
		}
		if cost > budget {
			break
		}
		end += size
		budget -= cost
	}
	return s[:end]
}
