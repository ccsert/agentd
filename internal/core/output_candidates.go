package core

import (
	"encoding/json"
	"strings"
)

type jsonSpan struct {
	start, end int
}

// outputJSONCandidates returns deduplicated syntactically valid JSON spans in
// priority order: whole trimmed summary, fenced blocks (last to first), then
// top-level balanced objects/arrays (last to first).
func outputJSONCandidates(summary string) []jsonSpan {
	var out []jsonSpan
	seen := make(map[jsonSpan]struct{})
	add := func(start, end int) {
		if end <= start {
			return
		}
		sp := jsonSpan{start: start, end: end}
		if _, exists := seen[sp]; exists {
			return
		}
		seen[sp] = struct{}{}
		out = append(out, sp)
	}

	if trimmed := strings.TrimSpace(summary); trimmed != "" && json.Valid([]byte(trimmed)) {
		start := strings.Index(summary, trimmed)
		add(start, start+len(trimmed))
		return out
	}

	fenced := fencedJSONRanges(summary)
	for i := len(fenced) - 1; i >= 0; i-- {
		add(fenced[i].start, fenced[i].end)
	}

	balanced := balancedJSONRanges(summary)
	for i := len(balanced) - 1; i >= 0; i-- {
		add(balanced[i].start, balanced[i].end)
	}
	return out
}

func fencedJSONRanges(summary string) []jsonSpan {
	var spans []jsonSpan
	var start, fence int
	var jsonFence bool
	offset := 0
	for line := range strings.SplitSeq(summary, "\n") {
		if fence == 0 {
			if idx := strings.Index(line, "```"); idx >= 0 {
				tail := line[idx:]
				count := len(tail) - len(strings.TrimLeft(tail, "`"))
				tag := strings.TrimSpace(tail[count:])
				fence = count
				jsonFence = tag == "" || strings.EqualFold(tag, "json")
				start = offset + len(line) + 1
			}
		} else {
			trimmed := strings.TrimSpace(line)
			count := len(trimmed) - len(strings.TrimLeft(trimmed, "`"))
			if count >= fence && trimmed[count:] == "" {
				if jsonFence && offset > start {
					if cand := strings.TrimSpace(summary[start:offset]); cand != "" && json.Valid([]byte(cand)) {
						rel := strings.Index(summary[start:offset], cand)
						spans = append(spans, jsonSpan{start: start + rel, end: start + rel + len(cand)})
					}
				}
				fence = 0
			}
		}
		offset += len(line) + 1
	}
	return spans
}

func balancedJSONRanges(summary string) []jsonSpan {
	var spans []jsonSpan
	for i := 0; i < len(summary); i++ {
		open := summary[i]
		if open != '{' && open != '[' {
			continue
		}
		end := matchJSONContainer(summary, i)
		if end > i && json.Valid([]byte(summary[i:end])) {
			spans = append(spans, jsonSpan{start: i, end: end})
			i = end - 1
		}
	}
	return spans
}

func matchJSONContainer(s string, start int) int {
	depth := 0
	inString := false
	escaped := false
	for i := start; i < len(s); i++ {
		c := s[i]
		if inString {
			if escaped {
				escaped = false
			} else if c == '\\' {
				escaped = true
			} else if c == '"' {
				inString = false
			}
			continue
		}
		switch c {
		case '"':
			inString = true
		case '{', '[':
			depth++
		case '}', ']':
			depth--
			if depth == 0 {
				return i + 1
			}
		}
	}
	return 0
}
