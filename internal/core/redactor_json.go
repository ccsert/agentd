package core

import (
	"encoding/json"
	"regexp"
	"strings"
)

var jsonString = regexp.MustCompile(`"(?:[^"\\]|\\.)*"`)

// Decode JSON strings before matching exact values, including PEM newlines
// and credentials containing quotes or backslashes.
func (r *Redactor) scrubJSON(raw string) (string, bool) {
	if !strings.Contains(raw, "\\") || !json.Valid([]byte(raw)) {
		return r.Scrub(raw)
	}
	var out strings.Builder
	start := 0
	for _, span := range jsonString.FindAllStringIndex(raw, -1) {
		out.WriteString(scrub(r, raw[start:span[0]]))
		token := raw[span[0]:span[1]]
		var decoded string
		if json.Unmarshal([]byte(token), &decoded) == nil {
			if clean, changed := r.Scrub(decoded); changed {
				encoded, _ := json.Marshal(clean)
				token = string(encoded)
			}
		}
		out.WriteString(token)
		start = span[1]
	}
	out.WriteString(scrub(r, raw[start:]))
	clean := out.String()
	return clean, clean != raw
}
