package core

import (
	"cmp"
	"regexp"
	"slices"
	"strings"
)

var secretPatterns = regexp.MustCompile(
	`(?i:\bBearer\s+[A-Za-z0-9\-._~+/]+=*)` +
		`|\bsk-[A-Za-z0-9\-_]{16,}\b` +
		`|\bgh[pousr]_[A-Za-z0-9]{20,}\b` +
		`|\b(?:AKIA|ASIA)[0-9A-Z]{16}\b` +
		`|\bAIza[0-9A-Za-z\-_]{35}\b` +
		`|\bxox[baprs]-[0-9A-Za-z-]{10,}\b` +
		`|\b(?:sk|rk)_(?:live|test)_[0-9A-Za-z]{16,}\b` +
		`|\bglpat-[0-9A-Za-z\-_]{20,}\b` +
		`|\beyJ[A-Za-z0-9_\-]{10,}\.[A-Za-z0-9_\-]{10,}\.[A-Za-z0-9_\-]{10,}\b` +
		`|-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z0-9 ]*PRIVATE KEY-----`,
)

// RegisterPattern adds a compiled rule for this Redactor. Nil rules and
// matches that consume no input are ignored.
func (r *Redactor) RegisterPattern(re *regexp.Regexp) {
	if re == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	next := *r.snapshot()
	// Isolate matching from later calls to Longest on the caller's regexp.
	next.patterns = append(slices.Clip(next.patterns), re.Copy())
	r.snap.Store(&next)
}

// These literals cover all case-sensitive rules above. Checking them before
// the regexp keeps ordinary output off the regexp engine's slow path.
var secretPrefixes = [...]string{
	"sk-", "ghp_", "gho_", "ghu_", "ghs_", "ghr_", "AKIA", "ASIA", "AIza",
	"xox", "sk_", "rk_", "glpat-", "eyJ", "-----BEGIN ",
}

func mightContainSecretPattern(text string) bool {
	for _, prefix := range secretPrefixes {
		if strings.Contains(text, prefix) {
			return true
		}
	}
	const bearer = "Bearer"
	for len(text) >= len(bearer) {
		i := strings.IndexAny(text[:len(text)-len(bearer)+1], "Bb")
		if i < 0 {
			break
		}
		if strings.EqualFold(text[i:i+len(bearer)], bearer) {
			return true
		}
		text = text[i+1:]
	}
	return false
}

func (s *redactorSnapshot) scrubPatterns(text string) string {
	var matches [][]int
	if mightContainSecretPattern(text) {
		matches = secretPatterns.FindAllStringIndex(text, -1)
	}
	if len(s.patterns) != 0 {
		for _, re := range s.patterns {
			matches = append(matches, re.FindAllStringIndex(text, -1)...)
		}
		slices.SortFunc(matches, func(a, b []int) int { return cmp.Compare(a[0], b[0]) })
	}
	if len(matches) == 0 {
		return text
	}

	var spans [][]int
	if s.hasNamed {
		spans = namedSpans(text, s.named)
	}
	var out strings.Builder
	end := 0
	for _, match := range matches {
		start, stop := match[0], match[1]
		if start == stop || insideNamedSpan(spans, start, stop) {
			continue
		}
		// Mask the full union when multiple rules match overlapping values.
		if start < end {
			end = max(end, stop)
			continue
		}
		out.WriteString(text[end:start])
		out.WriteString(redactedMarker)
		end = stop
	}
	if end == 0 {
		return text
	}
	out.WriteString(text[end:])
	return out.String()
}
